# Run08 Demo 1 · A5 双机 DDR 池

从 Windows 控制端通过 PyPTO 运行。控制端需要 Python 3.10+ 和已有
`a5dt-1`、`a5dt-2` SSH 别名。双方继续使用 Run011 的独立 Conda
环境和 CANN 9.3.0。两机 Host 需要 `gcc`、`umdk-urma-devel` 和
`udmac0d1e2` 的 EID 0。每次选择新的用例名和本地证据目录。

## Host 入口

```sh
python -B examples/a5_ddr_pool/host_run.py host-101 --evidence /path/to/host-101
```

两机先验证数据盘和加载路径，再分别起一个 Simpler POSIX_SHM owner。
每份 DDR allocation 为 384 KiB，256 KiB 可租用，两侧各有 64 KiB
保护区。目录按两份实际 allocation 记 768 KiB，租约和注册视图
不另计容量。各区域的 owner 独立仲裁其范围和发布版本。

跨机载荷通过 Host UDMA 的 URMA CTP 拷贝到原 DDR。owner 按租约
登记原 backing 子区间，客户端等本地完成队列的回执。owner 复核
原区域哈希后注销该段并发布版本。同机客户端映射并核对原 SHM
的身份。TCP 帧交换目录、租约、段描述符和回执，使用每轮临时
HMAC。Host 矩阵在两方向各取证 GET 和 PUT，全程用 Host 资源。

端点适配器使用 UFlow `uf-core/src/idl.rs` 的 placement、binding、
完成种类以及 `uf-daemon/src/pool_ranges.rs` 的 64 KiB 范围、
半开重叠、完整租约身份、单版本读和 Unknown 终态规则。它是 Demo
专属的 Host 协议适配，未改公共 daemon 协议。失败的准备写不修改
backing。故障用例在真实 UB 写完成后故意不发布该版本，进入
Unknown，验证冲突范围无法再获租约。测试确认传输已排空后标记
该范围 Invalid，再退役封闭的测试池。

## Device 入口

```sh
python -B examples/a5_ddr_pool/native_prepare.py native-101 --evidence /path/to/native-101 --cleanup-helper /path/to/a5_cleanup.py
python -B examples/a5_ddr_pool/device_run.py device-101 --native-build native-101 --native-proof /path/to/native-101/host-native-prepare.json --evidence /path/to/device-101 --memory-mode mapped-host
```

先用 Host 编译 HCOMM AIV 适配器。两端分别起新进程用设备 runner
实际加载同一产物，打印哈希与实际装入的 CANN 库。Host 预检通过后，
Device 入口先运行相同的 Host 功能用例，保持这一次的 A、B owner，
再发本轮 B 的读写租约。B rank 按 inode 校验映射了同一 DDR，
只登记两个 64 KiB 授权区间。HCCL rank graph 提供设备 UB CTP 端点。
HCOMM 在其中一个端点创建监听，两端通过控制消息交换实际端口，
再建立 AIV 通道。A rank 使用两个独立 HBM allocation，
在 AIV 中完成 1 KiB 的 `ReadNbi`、消费和异或变换、`WriteNbi`。
两个传输有各自的 `Drain` 和原生回执。B 的原 owner 根据整个区域和
guard 校验发布目标范围的新版本。读取 A 的 HBM 用于证据比对。

配对先等 a5dt-2 的 TaskQueue 实际分卡，再提交 a5dt-1。排队时间
不设上限，控制端在等卡期间续期两端 Host owner 和原 DDR 授权。
两个 runner 会合后才调用 ACL，执行受任务运行时限约束。
源与目的窗口和本次卡号分别从租约和 `TASK_DEVICE`
取得。默认测试显式 Host DDR 映射路径，也可在新用例选择
`--memory-mode direct-host` 单列直接 Host MR 行为。每轮保存选定
backend、ticket、同机提交及归还时间线，以及原始完成和释放记录。

核对物理路径时，两条 Device 命令可同加 `--transport hixl`。
这种用法从 Host 调用 CANN HIXL 的 `TransferSync`，报告物理方向
及原 backing 校验。AIV 验收基于默认 `--transport aiv` 的设备回执。

未知时保留 B 原 backing 和隔离范围，且记录原生释放未确认。
提交不确定时先按唯一用例查票。确认回到终态且卡锁归还后，
官方 helper 清理每轮 scratch。批次结束后使用同一 helper 的
`batch` 命令预检并清理该批次精确列出的 `native-*/build` 和
`native-*/host-tmp` 生成目录，保留原始日志和源码。
