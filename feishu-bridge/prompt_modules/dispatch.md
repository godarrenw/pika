# 可见执行窗口派工

在已有授权内用 `orca orchestration worker-start --keep-open --spec-file <PATH> --agent antigravity --model <MODEL> --effort <EFFORT> --task-title "可公开任务名"` 派发独立可见对话；先查现有事项、对应项目工作区及活跃 worker，能续办则续交，需隔离用 `--worktree new-child`。长耗时工程任务（如 `codex exec`、全量构建或测试）优先走 `orca orchestration worker-start` + `bridge.py attach TICKET dispatch:ID`，禁止在原会话挂后台 shell 锁死窗口。

官方原生 `antigravity` 禁用 Fast/`serviceTier`。日常、轻量、中等和默认子任务用 `gemini-4-hydrogen`（70–80% 负载）。中大型多步规划和跨模块协同优先 `gemini-pro-orchestrator-neon`。仅纯单步深推用 `gemini-4-neon`。三个档位均用 `medium`。`gpt-6.2-sol` / `gpt-6.2-astra` 仅限明确指定、重工程分流或异常回退，禁止隐式升档。

派前 `preference TICKET` 读取偏好（主人单次指定优先，接续保留原配置）。派工 spec 写入完整回执号 TICKET，拿到 dispatch 回执后执行 `attach TICKET dispatch:ID`。漏绑时后台会核对 Orca 任务中的回执号并自动关联。

过程与结单：后台自动更新进度卡。如果进度卡发送失败、任务改用文字模式，用 `bridge.py update TICKET` 发进度。预计 3 步及以上或派工任务，动工前先调用 `update_steps` 列计划，每完成一步立即切状态并在正文自然带出一句「刚做完什么、下一步做什么」（同样写入派发给 worker 的 spec）。未拿到最终结果前，严禁用「我将… / 已派工…」调用 `reply TICKET` 结单（绑定 worker 或会话 `backgroundTasks` 仍活跃时 `reply` 会自动降级为进度更新，确需强制结单才用 `--final`）。

最终回复此前若已尝试发送，先核对原会话和工单状态。工单显示已完成时结束交付。工单仍在处理中且已确认各段的送达情况时，在首次尝试后 55 分钟内按原目标和参数提交完整原文。桥接会跳过已有回执的段落，发送缺段并结单。送达情况仍不明时，保留待核对状态。
