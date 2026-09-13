# VS Code：本地写代码与调试

本项目建议使用本机 VS Code 写 Rust、看源码和断点调试。Devin/Codex 可辅助解释错误、查 API 和 review；沿用 [练习约定](EXERCISES.md)，核心实现先由你完成。

## 打开项目

在 zsh 中执行：

```sh
code /path/to/LearnDB
```

打开整个 LearnDB 文件夹，让编辑器找到 Cargo.toml。左侧先打开 `docs/DAY01.md` 和 `src/main.rs`。用 **Terminal → New Terminal** 打开终端，执行 `./lab doctor`。

## Rust 支持

- `rust-lang.rust-analyzer`：补全、类型提示、跳转定义、诊断。
- `vadimcn.vscode-lldb`：断点与单步调试。
- Rust `rust-src`：标准库源码导航。

参考：[VS Code 官方 Rust 指引](https://code.visualstudio.com/docs/languages/rust)。

## 第一个断点

1. 在 `src/main.rs` 的 `main` 函数第一条可执行语句旁点击行号左侧，设置断点。
2. 打开 **Run and Debug**，选择 **LearnDB: run query**。
3. 按 F5（Mac 功能键模式可能需要 Fn+F5）。配置先构建，再启动调试器。
4. 在 Variables 看变量；用 Step Over 逐行执行。当前默认执行聚合 SQL。

`LearnDB: explain query` 使用同一个 SQL 文件，并附加 `--explain`，显示查询计划。

`.vscode/tasks.json` 提供 build/check，`.vscode/launch.json` 固定工作目录为 LearnDB，因此 `data/tpch/*.parquet` 的相对路径能正确解析。当前配置使用默认 Cargo target 目录。

DataFusion 依赖已启用并编译。现在可以在 `ctx.sql(&sql).await?` 附近设置断点，再通过源码导航查看解析/规划路径。
