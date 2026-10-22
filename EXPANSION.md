# 宏展开观察记录

本文件摘录 `just expand` 生成的关键片段；服务端组织已改为用户显式调用
`Router` / `RpcRouter`，宏不再生成 worker 组。完整输出在：

```text
.tmp/expanded_rpc_services.rs
```

生成方式：

```console
$ MPTP_CARGO_OFFLINE=--offline just expand
```

脚本优先调用 `cargo expand`；本次生成时本机未安装 `cargo-expand`，因此回退到 nightly
自带的：

```console
$ cargo rustc --lib -- -Zunpretty=expanded
```

两者展开的是同一份宏。输出先经过 rustfmt，便于人工阅读；完整文件约 1.18 万行，其中大部分
是 `denco_macro` 与 `gen_mcf2` 生成的编码器 / future 状态机。

---

## 1. `SERVICE_PATH` 注入

```rust
pub trait WorkspaceService: Send + Sync {
    #[doc = " 本 service 在 interface 下的相对路径，由 `#[rpc(service = \"...\")]` 注入。"]
    const SERVICE_PATH: &'static str = "workspace";

    fn create_workspace(&self, name: String)
        -> impl TrMayCancel<'_, MayCancelOutput = RpcResult<Workspace>>;
    // ...
}
```

session service 同样得到：

```rust
const SERVICE_PATH: &'static str = "session";
```

## 2. owned body enum

工作区 service 的隐藏模块里生成了：

```rust
#[doc(hidden)]
pub mod __rpc_service_WorkspaceService {
    // ...
    #[allow(non_camel_case_types)]
    pub enum Call {
        create_workspace { name: String },
        list_workspaces,
        get_workspace { id: u64 },
        rename_workspace { id: u64, name: String },
        delete_workspace { id: u64 },
    }
    // ...
}
```

变体名 = 方法名，字段名 = 参数名。`denco_macro` 随后为它生成编码器；展开里可以看到变体
编号：

```rust
Call::create_workspace { name } => {
    encoder
        .encode_struct_variant("Call", 0u32, "create_workspace", 1usize)
        // ...
}
Call::list_workspaces => {
    encoder.encode_unit_variant("Call", 1u32, "list_workspaces") // ...
}
Call::get_workspace { id } => {
    encoder.encode_struct_variant("Call", 2u32, "get_workspace", 1usize) // ...
}
```

编号 0 / 1 / 2 / 3 / 4 直接对应方法声明顺序；**插入或重排方法会改变线上编号**。

## 3. 客户端代理 impl

```rust
impl<'__a, __C, __I> WorkspaceService
    for ::rpc_core_v1::client::ClientProxy<'__a, __C, __I>
where
    __C: ::rpc_core_v1::client::TrRpcClientConfig + Send + Sync + 'static,
    <__C as ::rpc_core_v1::x_deps::abs_mptp::client::config::TrConfig>::SharedConn: Sync,
    __I: ::rpc_core_v1::messaging::TrRpcInterface + Send + Sync + 'static,
{
    fn create_workspace(
        &self,
        name: String,
    ) -> impl ::rpc_core_v1::x_deps::abs_cancel::TrMayCancel<
        '_,
        MayCancelOutput = ::rpc_core_v1::messaging::RpcResult<Workspace>,
    > {
        let request: __rpc_service_WorkspaceService::Call =
            __rpc_service_WorkspaceService::Call::create_workspace { name };
        ::rpc_core_v1::client::call_unary_async::<
            __C,
            __I,
            __rpc_service_WorkspaceService::Call,
            Workspace,
        >(self, <Self as WorkspaceService>::SERVICE_PATH, request)
    }
    // ...
}
```

- 客户端代理只持有 `&MptpClient<C>`；interface 由 `I` 携带。
- 参数直接 move 进 body enum；没有额外参数结构体。
- 泛型名用 `__C` / `__I` / `#![allow]` 等低碰撞名字，避免与用户类型 `C` / `I` 冲突。

## 4. 服务端 dispatch

trait 里多出一个隐藏的默认方法：

```rust
pub trait WorkspaceService: Send + Sync {
    const SERVICE_PATH: &'static str = "workspace";

    #[doc(hidden)]
    fn __rpc_dispatch_async<'__f, __C, __X>(
        &'__f self,
        ctx: &'__f mut __X,
    ) -> impl ::rpc_core_v1::x_deps::abs_cancel::TrMayCancel<
        '__f,
        MayCancelOutput = ::rpc_core_v1::messaging::RpcResult<()>,
    > + '__f
    where
        Self: ::core::marker::Sized + '__f,
        __C: '__f,
        __X: ::rpc_core_v1::x_deps::abs_rpc_serv::service::TrRpcCallCtx<
            __C,
            Err = ::rpc_core_v1::messaging::RpcError,
        > + '__f,
    {
        __rpc_service_WorkspaceService::dispatch_async(self, ctx)
    }
}
```

隐藏模块里的 dispatch 现在泛型于上下文 `__X`，不再绑定 `RpcCallCtx`：

```rust
pub mod __rpc_service_WorkspaceService {
    // ...
    pub fn dispatch_async<'__f, __S, __C, __X>(
        service: &'__f __S,
        ctx: &'__f mut __X,
    ) -> impl TrMayCancel<'__f, MayCancelOutput = RpcResult<()>> + '__f
    where
        __S: WorkspaceService + '__f,
        __C: '__f,
        __X: TrRpcCallCtx<__C, Err = RpcError> + '__f,
    {
        DispatchAsync::<'__f, '__f, __S, __C, __X>::new(service, ctx)
    }
}
```

`DispatchAsync` 是 `gen_mcf2` 生成的具名可取消 future；展开里还能看到它的 `Future` /
`TrMayCancel` 实现与状态机。dispatch 的 step 函数负责：

1. `ctx.decode_call_async()` 解出 `Call`；
2. `match` 方法变体，调用 `service.<method>(...)`；
3. 成功写 `200 Ok`，失败按 `RpcError::status()` 写错误状态。

## 5. `service_of` 与显式组织

`#[rpc(service_of(ApiV1))]` 为服务端 impl 类型补一个 `TrRpcService` 实现：

```rust
impl<__C> ::rpc_core_v1::x_deps::abs_rpc_serv::service::TrRpcService<
    ApiV1,
    __C,
> for WorkspaceServiceImpl
where
    ApiV1: ::rpc_core_v1::messaging::TrRpcInterface,
{
    const SERVICE_PATH: &'static str = <WorkspaceServiceImpl as WorkspaceService>::SERVICE_PATH;
    type Err = ::rpc_core_v1::messaging::RpcError;

    fn dispatch_async<'__f, __X>(&'__f self, ctx: &'__f mut __X)
        -> impl TrMayCancel<'__f, MayCancelOutput = Result<(), Self::Err>> + '__f
    where
        __C: '__f,
        __X: TrRpcCallCtx<__C, Err = Self::Err> + '__f,
    {
        <WorkspaceServiceImpl as WorkspaceService>::__rpc_dispatch_async::<__C, __X>(self, ctx)
    }
}
```

服务端装配（`src/server.rs`）自己写：

```rust
let router = Router::<SrvCfg, _>::new()
    .call(|ctx| RpcRouter::<ApiV1>::new(ctx)
        .add_service::<WorkspaceServiceImpl>(move |_| WorkspaceServiceImpl::new_(store.clone()))
        .add_service::<SessionServiceImpl>(move |_| SessionServiceImpl::new_(store.clone())))
    .call(|ctx| RpcRouter::<ApiV2>::new(ctx)
        .add_service::<WorkspaceServiceImpl>(move |_| WorkspaceServiceImpl::new_(store)));
let server = MptpServer::<SrvCfg, _>::new(router);
```

## 6. 生成规模

| 部分 | 说明 |
|---|---|
| 用户手写 | `Workspace` / `Session`、两个 service trait、服务端业务实现、`Router` / `RpcRouter` 装配 |
| 宏生成 | `SERVICE_PATH`、隐藏 dispatch 方法、`Call` enum、客户端 impl、dispatch wrapper、`service_of` 的 `TrRpcService` impl |
| denco 派生 | 每个 body enum 的 `TrEncodable` / `TrDecodable` 状态机 |
| gen_mcf2 | 每个 dispatch 的具名 future、`Future` / `TrMayCancel` / 工厂实现 |

完整展开仍以派生宏与 future 状态机为主；业务相关、值得人工检查的是前五节列出的部分。
