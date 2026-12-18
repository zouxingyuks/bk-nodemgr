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
	"sort"

	"github.com/TencentBlueKing/bk-nodemgr/pkg/access"
	"github.com/TencentBlueKing/bk-nodemgr/pkg/contextx"
	"github.com/TencentBlueKing/bk-nodemgr/pkg/runtime/conv"
	"github.com/TencentBlueKing/bk-nodemgr/pkg/types"
)

func (executor *Executor) executeCompositePluginSubConfig(nCtx contextx.IContext, execution ExecutionParam, tasks []*ChangeTask) error {
	operator, err := access.GetVirtualUserBKUsername(nCtx)
	if err != nil {
		return fmt.Errorf("failed to get composition operator: %w", err)
	}
	// Projection batches must not split by source operation or spec: targets share an execution host.
	projected := make(map[int64][]*ChangeTask)
	ordinary := make(map[types.PluginSubConfigSourceOperation][]*ChangeTask)
	for _, task := range tasks {
		if task.composition == nil {
			return fmt.Errorf("composition declaration is missing")
		}
		if task.Action == ChangeActionComposeProjectedPluginSubConfigs {
			projected[task.Target.Host.HostID] = append(projected[task.Target.Host.HostID], task)
		} else {
			ordinary[task.composition.operation] = append(ordinary[task.composition.operation], task)
		}
	}
	if err := executor.executeProjectedCompositions(nCtx, execution, operator, projected); err != nil {
		return err
	}

	return executor.executeOrdinaryCompositions(nCtx, execution, operator, ordinary)
}

func (executor *Executor) executeProjectedCompositions(nCtx contextx.IContext, execution ExecutionParam,
	operator string, projected map[int64][]*ChangeTask) error {

	for _, hostID := range conv.MapKeyToSlice(projected) {
		batch := projected[hostID]
		sort.SliceStable(batch, func(i, j int) bool {
			if batch[i].specIndex != batch[j].specIndex {
				return batch[i].specIndex < batch[j].specIndex
			}

			return batch[i].composition.source.pluginName < batch[j].composition.source.pluginName
		})
		deployments, err := executor.compositionDeployments(nCtx, batch)
		if err != nil {
			return err
		}
		operations := conv.SliceToSlice(batch, func(task *ChangeTask) types.PluginSubConfigSourceOperation {
			return task.composition.operation
		})
		workflowID, err := executor.pluginManager.LaunchComposeProjectedPluginSubConfigs(nCtx, types.ComposeProjectedPluginSubConfigsParam{
			HostID: hostID, Operator: operator, DeployPolicyIDs: collectDeployPolicyIDs(batch),
			PluginDeployments: deployments, SourceOperations: operations,
		})
		if err != nil {
			return fmt.Errorf("failed to launch projected composition on host %d: %w", hostID, err)
		}
		if err := executor.recordWorkflowChild(nCtx, execution, batch, types.WorkflowDomainPlugin, workflowID); err != nil {
			return err
		}
	}

	return nil
}

func (executor *Executor) executeOrdinaryCompositions(nCtx contextx.IContext, execution ExecutionParam,
	operator string, ordinary map[types.PluginSubConfigSourceOperation][]*ChangeTask) error {

	for operation, batch := range ordinary {
		deployments, err := executor.compositionDeployments(nCtx, batch)
		if err != nil {
			return err
		}
		hostIDs := conv.SliceUnique(conv.SliceToSlice(batch, func(task *ChangeTask) int64 { return task.Target.Host.HostID }))
		workflowID, err := executor.pluginManager.LaunchComposePluginSubConfig(nCtx, types.ComposePluginSubConfigParam{
			HostIDs: hostIDs, BizIDs: collectTargetBizIDs(batch), Operator: operator, DeployPolicyIDs: collectDeployPolicyIDs(batch),
			PluginDeployments: deployments, SourceOperation: operation,
		})
		if err != nil {
			return fmt.Errorf("failed to launch composition: %w", err)
		}
		if err := executor.recordWorkflowChild(nCtx, execution, batch, types.WorkflowDomainPlugin, workflowID); err != nil {
			return err
		}
	}

	return nil
}

func (executor *Executor) compositionDeployments(nCtx contextx.IContext, tasks []*ChangeTask) ([]*types.PluginDeployment, error) {
	plugins := make([]*types.Plugin, 0)
	deployments := make([]*types.PluginDeployment, 0, len(tasks))
	for _, task := range tasks {
		composition := task.composition
		source := composition.source
		if composition.operation == types.PluginSubConfigSourceInstall {
			plugins = append(plugins, &types.Plugin{TenantID: nCtx.TenantID(), Name: source.pluginName, PkgName: source.pluginPkgName,
				Group: fmt.Sprintf("%d", task.DeployPolicyID), Memo: fmt.Sprintf("this plugin is created by deploy policy %d", task.DeployPolicyID)})
		}
		deployments = append(deployments, types.NewPluginDeployment(&types.PluginDeploymentInfo{
			Process: types.Process{TenantID: nCtx.TenantID(), HostID: task.Target.Host.HostID,
				BizID: task.Target.Host.Static.BizID, PluginName: source.pluginName},
			ConfigSource:                getTaskConfigSource(task),
			InstallOptions:              types.PluginDeploymentInstallOptions{Version: source.version, RenewSubConfig: true},
			ApplyPluginSubConfigOptions: composition.options,
		}, &types.PluginDeploymentPluginConf{CustomConfigContext: source.customConfigContext}))
	}
	if len(plugins) > 0 {
		if err := executor.daoPlugin.UpsertManyPlugins(nCtx, plugins...); err != nil {
			return nil, fmt.Errorf("failed to upsert composition source plugins: %w", err)
		}
	}

	return deployments, nil
}
