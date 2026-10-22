# mptp_cs_smoke

一个 **compio + Unix domain socket** 的 RPC 客户端/服务端示例，协议场景与
[`rpc_demo`](../mptp_rpc/rpc_demo) 相同：workspace / session 两个 service，`ApiV1` 同时
包含两者，`ApiV2` 只包含 workspace。

客户端代理、body enum、服务端 dispatch 与 interface 契约由
[`rpc_svc_macro`](../mptp_rpc/rpc_svc_macro) 生成；服务端如何组织 service 由使用者显式
调用 `Router` / `RpcRouter` 完成。客户端和服务端各自是独立进程。

---

## 1. 怎么跑

需要 Nightly 工具链（`#![feature(impl_trait_in_assoc_type)]`），以及同仓的 `mptp_rpc`、
`buffex.rs` 路径依赖。

```console
$ MPTP_CARGO_OFFLINE=--offline just demo
```

也可以分两个终端：

```console
# 终端 1
$ just server /tmp/mptp_cs_smoke.sock

# 终端 2
$ just client /tmp/mptp_cs_smoke.sock
```

其余配方：

```console
$ just check
$ just test
$ just clippy
```

## 2. 协议层

[`src/lib.rs`](src/lib.rs) 只写用户真正要写的东西：

```rust
#[rpc(service = "workspace")]
pub trait WorkspaceService { /* create / list / get / rename / delete */ }

#[rpc(service = "session")]
pub trait SessionService { /* create / list / get / rename / delete */ }

#[rpc(path = "api/v1", services = [WorkspaceService, SessionService])]
pub struct ApiV1;

#[rpc(path = "api/v2", services = [WorkspaceService])]
pub struct ApiV2;
```

宏负责：

- 两个 service 的 `SERVICE_PATH`、owned body enum、客户端代理 impl、服务端 dispatch；
- 两个 interface 的 `TrRpcInterface` / `ServiceSelector`；
- 服务端 impl 上的 `#[rpc(service_of(ApiV1))]` / `#[rpc(service_of(ApiV2))]` 关联；
- 不再生成 `Worker`、队列或 interface worker 组。

## 3. 传输与运行时

[`src/conn.rs`](src/conn.rs) 把 compio 的 `UnixStream` 接到 `buffex_compio_adapt` 的
`BuffRead` / `BuffWrite`，再握手成 `smux_v1` 连接。

- [`src/server.rs`](src/server.rs) 实现两个 service，并用
  `Router::new().call(|ctx| RpcRouter::<ApiV1>::new(ctx).add_service::<Impl>(...))`
  显式注册 `ApiV1` 与 `ApiV2`；
- [`src/client.rs`](src/client.rs) 用宏生成的代理跑一轮 workspace / session CRUD，再通过
  `ApiV2` 验证多 interface 路由。

## 4. 验收与根因

`just demo` 会完成 11 条 RPC：

```text
创建 workspace -> ...
...
通过 ApiV2 再列一次 workspace -> []
```

实现过程中暴露过一个真实问题：同一连接第二次 RPC 会卡在建流阶段。根因不在
compio 适配器，而在 `mptp_smux` 的 worker 收尾 `drain`：

- 请求体是 chunked 编码，MessagePack 解码器解完值后会留下 2 字节的零终止块；
- 旧的 `drain_to_eof_inner_async_` 只用 `iter_slices()` 看一眼段就 drop，段内消费量没有
  推进，于是同一段被无限读回；
- 该 worker 在 compio 的单线程运行时上忙转，饿死了 smux 的解复用 / 复用循环，第二次
  `ACCEPT` 发不出去。

修复方式是在丢弃前用 `move_items_to_buff` 把段真正搬进栈上暂存，推进消费量。修复后
11 条 RPC、两个 interface 都能在同一条连接上完成。
