<!--
Copyright 2026 StateKnot contributors
SPDX-License-Identifier: Apache-2.0
-->

# StateKnot 独立维护规则

项目负责人授权 Codex 独立维护本框架。用户负责试用和反馈，无需逐项审查、批准或合并日常变更。

1. 从最新的 `main` 出发，按[里程碑](docs/production-milestones-2026-10-08.zh-CN.md)顺序推进。每次变更先核对项目初衷、当前验收项和范围，按[贡献指南](CONTRIBUTING.md)完成开发、测试、自审、推送和 PR。
2. 核对目标分支、待合并提交、评审意见及 CI。适用检查通过、问题已解决后，直接合并并核对远端 `main`，无需再向用户确认。若唯一障碍是单维护者无法批准自己的 PR，可使用已有管理员权限合并该提交。不得将自审记为独立评审，不得跳过失败、取消或未执行的必需检查。
3. 保留分支保护及[治理规则](GOVERNANCE.md)。合并不代表 RFC 已获接受、里程碑已验收或获准发布。按实际证据记录结果与剩余风险。
