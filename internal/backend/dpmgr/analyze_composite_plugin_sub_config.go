/*
 * TencentBlueKing is pleased to support the open source community by making
 * 蓝鲸智云 - 节点管理 (BlueKing - Node Management) available.
 * Copyright (C) Tencent. All rights reserved.
 * Licensed under the MIT License (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://opensource.org/licenses/MIT
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on
 * an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND,
 * either express or implied. See the License for the
 * specific language governing permissions and limitations under the License.

 * We undertake not to change the open source license (MIT license) applicable

 * to the current version of the project delivered to anyone in the future.
 */

package dpmgr

import (
	"fmt"
	"maps"
	"path"
	"strings"

	"github.com/TencentBlueKing/bk-nodemgr/pkg/contextx"
	"github.com/TencentBlueKing/bk-nodemgr/pkg/runtime/conv"
	"github.com/TencentBlueKing/bk-nodemgr/pkg/types"
)

type compositePluginParam struct {
	pluginPkgName       string
	version             string
	customConfigContext map[string]any
	placementHostIDs    []int64
	apply               *types.DeploySpecApplyPluginSubConfigParam
	projected           bool
}

type compositionTask struct {
	source    pluginPkgTaskParam
	operation types.PluginSubConfigSourceOperation
	options   types.PluginDeploymentApplyPluginSubConfigOptions
}

func getCompositePluginParam(spec *types.DeploySpec) (*compositePluginParam, error) {
	switch spec.Type() {
	case types.DeploySpecTypeSpecifyPluginPkgAndApplySubConfig:
		param, err := spec.GetSpecifyPluginPkgAndApplySubConfigParam()
		if err != nil {
			return nil, fmt.Errorf("failed to get composite plugin param: %w", err)
		}

		return &compositePluginParam{pluginPkgName: param.PluginPkgName, version: param.Version,
			customConfigContext: param.CustomConfigContext, apply: param.ApplyPluginSubConfig}, nil
	case types.DeploySpecTypeProjectPluginPkgToHostsAndApplySubConfig:
		param, err := spec.GetProjectPluginPkgToHostsAndApplySubConfigParam()
		if err != nil {
			return nil, fmt.Errorf("failed to get projected composite plugin param: %w", err)
		}

		return &compositePluginParam{pluginPkgName: param.PluginPkgName, version: param.Version,
			customConfigContext: param.CustomConfigContext, apply: param.ApplyPluginSubConfig,
			placementHostIDs: param.PlacementHostIDs, projected: true}, nil
	default:
		return nil, fmt.Errorf("unsupported composite spec type: %s", spec.Type())
	}
}

func compositeConfigSetPrefix(policyID int64, specType types.DeploySpecType, specIndex int) string {
	return fmt.Sprintf("%s_composite_%s_%d_", genDeployPolicyProcessConfigSet(policyID), specType, specIndex)
}

func newCompositionTask(params *AnalyzeParams, param *compositePluginParam, source *types.Target) *compositionTask {
	pluginName := genPluginNameForSpecifyPluginPkg(param.pluginPkgName, params.DeployPolicyID, source.ServiceInstance.ModuleID)
	if param.projected {
		pluginName = genPluginNameForProjectPluginPkgToHosts(param.pluginPkgName, params.DeployPolicyID,
			source.ServiceInstance.ModuleID, source.ServiceInstance.HostID)
	}
	set := fmt.Sprintf("%s%d_%d", compositeConfigSetPrefix(params.DeployPolicyID, params.Spec.Type(), params.specIndex),
		source.ServiceInstance.ModuleID, source.Host.HostID)
	details := make([]*types.PluginConfigDetail, 0, len(param.apply.ConfigFilesDetail))
	for _, detail := range param.apply.ConfigFilesDetail {
		copyDetail := *detail
		ext := path.Ext(detail.TemplateName)
		copyDetail.Name = fmt.Sprintf("%s_%s%s", strings.TrimSuffix(detail.TemplateName, ext), set, ext)
		details = append(details, &copyDetail)
	}

	return &compositionTask{
		source: pluginPkgTaskParam{pluginName: pluginName, pluginPkgName: param.pluginPkgName,
			version: param.version, customConfigContext: param.customConfigContext},
		operation: types.PluginSubConfigSourceNone,
		options: types.PluginDeploymentApplyPluginSubConfigOptions{PluginName: param.apply.PluginName, Set: set,
			ConfigFilesDetail: details, CustomConfigContext: param.apply.CustomConfigContext,
			PluginInfoFieldMapping: param.apply.PluginInfoFieldMapping},
	}
}

func (analyzer *Analyzer) analyzeCompositePluginSubConfig(nCtx contextx.IContext, params *AnalyzeParams) ([]*ChangeTask, error) {
	if err := validateCompositeTargets(params.Targets); err != nil {
		return nil, err
	}
	param, err := getCompositePluginParam(params.Spec)
	if err != nil {
		return nil, err
	}
	hostIDs := conv.SliceUnique(conv.SliceToSlice(params.Targets, func(target *types.Target) int64 { return target.Host.HostID }))
	placementHosts := make(map[int64]*types.Host)
	if param.projected {
		hostIDs = param.placementHostIDs
		placementHosts, err = analyzer.listPlacementHostMap(nCtx, hostIDs)
		if err != nil {
			return nil, fmt.Errorf("failed to get composite placement hosts: %w", err)
		}
	}
	processMap := make(map[string]*types.Process)
	if len(hostIDs) > 0 {
		processMap, err = analyzer.listProjectPluginPkgProcessMap(nCtx, param.pluginPkgName, hostIDs)
		if err != nil {
			return nil, fmt.Errorf("failed to get composite source processes: %w", err)
		}
	}
	mainConfigs, err := analyzer.listPluginMainConfigMap(nCtx, processMap)
	if err != nil {
		return nil, fmt.Errorf("failed to get composite source configs: %w", err)
	}
	configs, err := analyzer.listCompositeConfigs(nCtx, params, param.apply.PluginName)
	if err != nil {
		return nil, err
	}
	tasks := make([]*ChangeTask, 0)
	desired := make(map[string]struct{})
	targets := make(map[int64]*types.Target)
	for _, source := range params.Targets {
		executionTargets, err := compositeExecutionTargets(param, source, placementHosts)
		if err != nil {
			return nil, err
		}
		for _, target := range executionTargets {
			composition := newCompositionTask(params, param, source)
			key := genProcessUniqueID(target.Host.HostID, composition.source.pluginName)
			composition.operation = compositeSourceOperation(processMap[key], mainConfigs[key], param)
			targets[target.Host.HostID] = target
			collectCompositeDesiredConfigs(desired, target.Host.HostID, composition.options.ConfigFilesDetail)
			if task := compositeChangeTask(params, param, source, target, composition, configs[target.Host.HostID]); task != nil {
				tasks = append(tasks, task)
			}
		}
	}
	deleteTasks, err := analyzer.compositeDeleteTasks(nCtx, params, param.apply.PluginName, configs, desired, targets)
	if err != nil {
		return nil, err
	}

	return append(tasks, deleteTasks...), nil
}

func validateCompositeTargets(targets []*types.Target) error {
	for _, target := range targets {
		if target == nil {
			return fmt.Errorf("composite source target is nil")
		}
		if target.Host.HostID <= 0 || target.Host.Static == nil {
			return fmt.Errorf("composite source host identity or static data is missing")
		}
	}

	return nil
}

func compositeChangeTask(params *AnalyzeParams, param *compositePluginParam, source, target *types.Target,
	composition *compositionTask, configs map[string]*types.ProcessConfig) *ChangeTask {

	if composition.operation == types.PluginSubConfigSourceNone && !compositeTargetChanged(composition.options, configs) {
		return nil
	}
	action := ChangeActionComposePluginSubConfig
	if param.projected {
		action = ChangeActionComposeProjectedPluginSubConfigs
	}

	return &ChangeTask{DeployPolicyID: params.DeployPolicyID, Action: action,
		Spec: params.Spec, Target: target, ConfigSource: source, composition: composition}
}

func compositeExecutionTargets(param *compositePluginParam, source *types.Target, hosts map[int64]*types.Host) ([]*types.Target, error) {
	if !param.projected {
		return []*types.Target{source}, nil
	}
	if err := validateProjectPluginPkgSourceTarget(source); err != nil {
		return nil, err
	}
	targets := make([]*types.Target, 0, len(param.placementHostIDs))
	for _, hostID := range param.placementHostIDs {
		targets = append(targets, newProjectPluginPkgTarget(hosts[hostID], source.ServiceInstance))
	}

	if err := validateCompositeTargets(targets); err != nil {
		return nil, fmt.Errorf("invalid composite placement targets: %w", err)
	}

	return targets, nil
}

func compositeSourceOperation(process *types.Process, configs []*types.ProcessConfig,
	param *compositePluginParam) types.PluginSubConfigSourceOperation {

	if process == nil {
		return types.PluginSubConfigSourceInstall
	}
	if process.Info.Version != param.version {
		return types.PluginSubConfigSourceUpgrade
	}
	if pluginMainConfigContextChanged(configs, param.customConfigContext) {
		return types.PluginSubConfigSourceApplyConfig
	}

	return types.PluginSubConfigSourceNone
}

func compositeConfigKey(hostID int64, name string) string { return fmt.Sprintf("%d/%s", hostID, name) }

func collectCompositeDesiredConfigs(desired map[string]struct{}, hostID int64, details []*types.PluginConfigDetail) {
	for _, detail := range details {
		desired[compositeConfigKey(hostID, detail.Name)] = struct{}{}
	}
}

func (analyzer *Analyzer) listCompositeConfigs(nCtx contextx.IContext, params *AnalyzeParams,
	pluginName string) (map[int64]map[string]*types.ProcessConfig, error) {

	cond := &types.ProcessConfigCondition{ExactInclude: &types.ProcessConfigExactFields{
		ProcessName: []string{pluginName}, IsMainConfig: []bool{false},
	}}
	configs, _, err := analyzer.daoProcessConfig.ListProcessConfigs(nCtx, types.UnlimitedPage(), cond)
	if err != nil {
		return nil, fmt.Errorf("failed to list composite target configs: %w", err)
	}
	prefix := compositeConfigSetPrefix(params.DeployPolicyID, params.Spec.Type(), params.specIndex)
	owned := make([]*types.ProcessConfig, 0)
	for _, config := range configs {
		if config != nil && strings.HasPrefix(config.Set, prefix) {
			owned = append(owned, config)
		}
	}

	return groupProcessConfigsByHost(owned), nil
}

func compositeTargetChanged(options types.PluginDeploymentApplyPluginSubConfigOptions, configs map[string]*types.ProcessConfig) bool {
	for _, detail := range options.ConfigFilesDetail {
		config := configs[genProcessConfigUniqueID(detail.Name, false)]
		if config == nil || config.Set != options.Set || config.TemplateName != detail.TemplateName {
			return true
		}
		// Stored context includes workflow-owned bindings. Compare only the user's declaration here.
		context := maps.Clone(config.CustomConfigContext)
		if options.PluginInfoFieldMapping.BindIP != "" {
			delete(context, options.PluginInfoFieldMapping.BindIP)
		}
		if options.PluginInfoFieldMapping.BindPort != "" {
			delete(context, options.PluginInfoFieldMapping.BindPort)
		}
		if !sameCustomConfigContext(context, options.CustomConfigContext) {
			return true
		}
	}

	return false
}

func (analyzer *Analyzer) compositeDeleteTasks(nCtx contextx.IContext, params *AnalyzeParams, pluginName string,
	configs map[int64]map[string]*types.ProcessConfig, desired map[string]struct{}, targets map[int64]*types.Target) ([]*ChangeTask, error) {

	deletes := make(map[int64][]*types.PluginConfigDetail)
	seen := make(map[string]struct{})
	for hostID, hostConfigs := range configs {
		for _, config := range hostConfigs {
			if _, ok := desired[compositeConfigKey(hostID, config.Name)]; ok {
				continue
			}
			addDeleteSubConfigDetail(deletes, seen, hostID, convProcessConfigToPluginConfigDetail(config))
		}
	}
	processes, err := analyzer.listProcessMap(nCtx, pluginName, conv.MapKeyToSlice(deletes))
	if err != nil {
		return nil, fmt.Errorf("failed to get composite cleanup targets: %w", err)
	}

	return genSpecifyPluginSubConfigTemplateDeleteTasks(params.DeployPolicyID, pluginName, nil, targets, deletes, processes)
}
