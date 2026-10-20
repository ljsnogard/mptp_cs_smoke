# mptp_cs_smoke

`rpc_svc_macro` 的宏展开演示场地。

这个 crate 以前是 `mptp_core` 的端到端冒烟；那套代码已经移除（git 历史保留）。现在它只做
一件事：**按 `rpc_demo` 的场景定义 workspace / session 两个 service trait，让
`#[rpc(service = "...")]` 生成模板代码，再用 `cargo expand` 观察生成结果。**

不建立真实连接，不选运行时，也不依赖已经消失的 `mptp_core`。真实 UDS + MPTP 链路仍由
[`rpc_demo`](../mptp_rpc/rpc_demo) 覆盖。

---

## 1. 场景

与 `rpc_demo` 的 `protocol_.rs` 相同：

- 业务载体：`Workspace { id, name }`、`Session { id, workspace_id, title }`；
- 工作区 service：`create_workspace` / `list_workspaces` / `get_workspace` /
  `rename_workspace` / `delete_workspace`；
- 会话 service：`create_session` / `list_sessions` / `get_session` /
  `rename_session` / `delete_session`；
- interface：`ApiV1 = "api/v1"`、`ApiV2 = "api/v2"`（interface 宏尚未实现，仍手写
  `TrRpcInterface`）。

带宏的 service 定义见 [`src/lib.rs`](src/lib.rs)：

```rust
#[rpc(service = "workspace")]
pub trait WorkspaceService: Send + Sync {
    fn create_workspace(
        &self,
        name: String,
    ) -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Workspace>>;
    // ...
}
```

宏负责：

- 注入 `const SERVICE_PATH: &'static str = "workspace";`；
- 生成隐藏模块 `__rpc_service_WorkspaceService` 里的 owned body enum `Call`；
- 生成 `impl WorkspaceService for ClientProxy<'_, C, I>`；
- 生成服务端 `dispatch_async`。

用户仍然负责业务实现（`impl WorkspaceService for WorkspaceServiceImpl`）。集成测试里用
`gen_mcf2` 造了 `MockWorkspaceService` / `MockSessionService`，证明生成代码能与真实用户
实现一起编译。

## 2. 怎么跑

前置：Nightly 工具链（`#![feature(impl_trait_in_assoc_type)]`），以及同仓的
`mptp_rpc` 路径依赖。本机 cargo 的 git 缓存若只读，请带离线开关：

```console
$ MPTP_CARGO_OFFLINE=--offline just test
```

```console
$ just test
$ just check
$ just clippy
```

`cargo test` 会运行 3 个 `#[test]`：service 路径组合、workspace body enum 编解码、
session body enum 编解码；此外测试文件里还有客户端代理与服务端 dispatch 的编译期检查
（它们不一定被运行时调用，但必须编译通过）。

## 3. 观察宏展开

```console
$ just expand
```

脚本优先调用 `cargo expand`；如果本机没装 `cargo-expand`，会回退到 nightly 自带的
`cargo rustc -- -Zunpretty=expanded`，展开的是同一份宏。

输出固定写到：

```text
.tmp/expanded_rpc_services.rs
```

展开后的关键片段摘要见 [EXPANSION.md](EXPANSION.md)。

脚本会检查展开结果里是否包含：

- `SERVICE_PATH`；
- `__rpc_service_WorkspaceService` / `__rpc_service_SessionService`；
- `"workspace"` / `"session"`；
- `ClientProxy`。

想看 `cargo expand` 原版输出，可先装工具：

```console
$ cargo install cargo-expand --locked
$ just expand
```

展开后重点看这几块：

```text
pub trait WorkspaceService: Send + Sync {
    const SERVICE_PATH: &'static str = "workspace";
    // 用户写的方法原样保留
}

pub mod __rpc_service_WorkspaceService {
    pub enum Call { create_workspace { name: String }, ... }
    pub fn dispatch_async<...>(...) -> impl TrMayCancel<...>
}

impl<'__a, __C, __I> WorkspaceService for ClientProxy<'__a, __C, __I> {
    fn create_workspace(...) { /* 构造 Call，调用 call_unary_async */ }
}
```

## 4. 与 `rpc_demo` 的差异与限制

- **错误类型**：`rpc_demo` 用自定义 `ServiceError`；宏要求统一使用
  `core_rpc_mptp_smux_v1::RpcResult` / `RpcError`。业务错误可放进
  `RpcError::Service { status, message }`。
- **body enum**：`denco_macro` 当前不支持带生命周期参数的派生类型，所以客户端与服务端
  共用一个 owned body enum；`&str` / `&[u8]` / `&String` / `&Vec<u8>` / `&Copy` 标量会在
  客户端转成 owned 字段。本 demo 的 `rpc_demo` 同款方法参数全是 owned，因此不受影响。
- **interface 宏 / router / worker**：尚未实现。这里只能验证到 service 宏生成的客户端
  impl 与单次调用 dispatch；真正注册到 `MptpServer` 的两级路由仍是 `rpc_demo` 的手写版本。
- **变体顺序**：body enum 的变体顺序由方法声明顺序决定；稳定协议上只应在末尾追加方法。
