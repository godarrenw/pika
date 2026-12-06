# 可见执行窗口派工

在已有授权内用 `orca orchestration worker-start --keep-open --spec-file <PATH> --agent antigravity --model <MODEL> --effort <EFFORT> --task-title "可公开任务名"` 派发独立可见对话；先查现有事项、对应项目工作区及活跃 worker，能续办则续交，需隔离用 `--worktree new-child`。

官方原生 `antigravity` 禁用 Fast/`serviceTier`。日常、轻量、中等和默认子任务用 `gemini-4-hydrogen`（70–80% 负载）。中大型多步规划和跨模块协同优先 `gemini-pro-orchestrator-neon`。仅纯单步深推用 `gemini-4-neon`。三个档位均用 `medium`。`gpt-6.2-sol` / `gpt-6.2-astra` 仅限明确指定、重工程分流或异常回退，禁止隐式升档。

派前 `preference TICKET` 读取偏好（主人单次指定优先，接续保留原配置）。拿到 dispatch 回执立即 `attach TICKET dispatch:ID`，3 步及以上用 `update_steps` 维护受众可见进度。
