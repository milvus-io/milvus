# QueryNode 本地文件写入接口设计

QueryNode 加载索引和字段时，根据**谁决定写入位置**选择[写入器](../../../internal/core/src/storage/FileWriter.h)。调用方可以在打开前选择缓冲 I/O 或直接 I/O（Direct I/O）。[异步写入设计](20261119-io-uring-positioned-writer.md)介绍两种执行后端，[写入限速设计](20261117-async-local-write-admission.md)介绍共享的带宽预算。

## 设计决定

| | `SequentialFileWriter` | `PositionedFileWriter` |
|---|---|---|
| 典型场景 | 按顺序拼接下载内容、序列化 Bitmap 索引 | 并发下载索引分片、写入 mmap chunk |
| 打开文件 | 无需提供最终长度 | 必须声明逻辑长度，允许为零 |
| 写入位置 | 写入器按调用顺序追加 | 调用方指定字节偏移 |
| 并发约束 | 等上一次追加完成后再发起下一次 | 可以并发写入互不重叠的范围 |
| Direct I/O | 写入器负责对齐 | 调用方保证范围对齐，写入器处理源地址和尾块 |
| 成功结束 | 返回实际追加的逻辑字节数 | 无返回值，按声明长度截断或扩展，允许空洞 |

原来的 `FileWriter` 用缓冲区容量区分写入方式。调用方即使打开顺序文件，也能通过编译调用 `WriteAtAsync()`，直到运行时才发现错误。现在编译器会拒绝这种调用。两个类型通过组合共享内部的 `detail::FileHandle`，由它管理文件描述符、后端、调度顺序、限速、短写重试、截断和关闭。只有顺序写入器分配追加缓冲区。

## 公开接口

| 操作 | 同步调用 | 异步调用 |
|---|---|---|
| 打开文件 | 静态方法 `Open()` | 静态方法 `OpenAsync()` |
| 顺序写 | `writer->Write(...)` | `co_await writer->WriteAsync(...)` |
| 指定偏移写 | 现有调用方均使用异步接口 | `co_await writer->WriteAtAsync(...)` |
| 结束写入 | `writer->Finish()` | `co_await writer->FinishAsync()` |

两个类型都通过私有构造函数初始化状态，打开一次文件，成功后返回 `std::unique_ptr`，失败时抛出异常。原先直接构造局部对象的调用方每个文件会多一次写入器对象的堆分配。

**打开时会创建新文件或清空已有文件。** 两个写入器都独占文件描述符，禁止复制。以下声明省略私有成员和属性。

```cpp
namespace milvus::storage {

enum class WriteMode : uint8_t { BUFFERED = 0, DIRECT = 1 };

struct FileWriterOptions {
    io::Priority priority;
    AsyncFileIO::Backend backend;
    std::optional<WriteMode> mode{};
    std::optional<LoadOrder> order{};
    bool fdatasync_on_finish{false};
};

class SequentialFileWriter {
 public:
    static std::unique_ptr<SequentialFileWriter>
    Open(std::string path, FileWriterOptions options);

    static folly::coro::Task<std::unique_ptr<SequentialFileWriter>>
    OpenAsync(std::string path, FileWriterOptions options);

    void Write(const void* data, size_t size,
               const folly::CancellationToken& token = {});
    folly::coro::Task<void> WriteAsync(const void* data, size_t size);

    size_t Finish(const folly::CancellationToken& token = {});
    folly::coro::Task<size_t> FinishAsync();
};

class PositionedFileWriter {
 public:
    static std::unique_ptr<PositionedFileWriter>
    Open(std::string path, size_t file_size, FileWriterOptions options);

    static folly::coro::Task<std::unique_ptr<PositionedFileWriter>>
    OpenAsync(std::string path, size_t file_size, FileWriterOptions options);

    folly::coro::Task<void>
    WriteAtAsync(size_t offset, const void* data, size_t size,
                 folly::CancellationToken token = {});

    void Finish();
    folly::coro::Task<void> FinishAsync();
};

}  // namespace milvus::storage
```

### 打开选项

- `priority` 决定限速优先级和默认写入模式。显式设置的 `mode` 优先。省略时，HIGH 使用缓冲 I/O，其他优先级使用全局配置。
- `backend` 由调用方显式指定。加载入口调用 `AsyncFileIO::CaptureWriteContext()`，把后端和调度顺序一起保存到 `LocalFileWriteContext`。同一次加载的文件准备、写入、结束和清理复用这份选择。独立操作可以在打开前读取 `AsyncFileIO::GetBackend()`。
- `order` 记录加载任务的调度优先级和序号。未指定时，写入器在打开时根据当前执行器和写入优先级决定顺序。同步等待可能丢失原执行器携带的紧急优先级和序号，所以提前同步创建文件的加载任务也要提供 `order`。
- `fdatasync_on_finish` 让缓冲 I/O 在映射或关闭前同步文件数据。Direct I/O 跳过这一步。

全局配置由 QueryNode 初始化和更新。新打开的写入器在同一把锁下读取写入模式和缓冲区大小，已打开的文件保留原有选择。所有写入器共享可动态更新的限速器。

### 顺序写

同步调用在 `Write()` 返回后可以复用源缓冲区。异步调用要等到 `WriteAsync()` 完成后才能复用。写入器按照已完成块的逻辑字节数计算下一块偏移，两个后端都使用显式偏移写入。

```cpp
const FileWriterOptions options{.priority = io::Priority::LOW,
                                .backend = writes.backend, .order = writes.order};
auto writer = SequentialFileWriter::Open(path, options);
writer->Write(data, size, token);
const auto written = writer->Finish(token);
```

```cpp
auto writer = co_await SequentialFileWriter::OpenAsync(path, options);
co_await writer->WriteAsync(data, size);
const auto written = co_await writer->FinishAsync();
```

### 指定偏移写

下面的例子先写后 5 KiB，再写前 3 KiB。分片边界在 3 KiB 处，无法满足 Direct I/O 的对齐要求，打开时选择缓冲 I/O。并发提交时，也要等两次写入都成功后才能结束文件。

```cpp
auto writer = co_await PositionedFileWriter::OpenAsync(
    path, 8192,
    {.priority = io::Priority::LOW, .backend = writes.backend,
     .mode = WriteMode::BUFFERED, .order = writes.order});
co_await writer->WriteAtAsync(3072, second, 5120);
co_await writer->WriteAtAsync(0, first, 3072);
co_await writer->FinishAsync();
```

## Direct I/O 对齐约定

按当前实现采用 **4 KiB** 对齐。所有长度和偏移都以字节计。非空写必须提供有效的源地址。

### 顺序写

调用方可以传入任意长度和地址。写入器将未刷出的数据留在缓冲区，后续请求可以接着填充。结束时，将最后一个块补零写出，再用 `ftruncate` 恢复逻辑长度。

例如，依次追加 3 KiB、5 KiB 和 2 KiB，逻辑长度为 10 KiB。Direct I/O 最后补零至 12 KiB。截断后，文件长度和 `Finish()` 的返回值都是 10 KiB。

### 指定偏移写

先检查非空写入范围满足 `offset <= file_size` 且 `size <= file_size - offset`，避免加法溢出。Direct I/O 还需要满足以下条件。

| 情况 | 处理方式 |
|---|---|
| 源地址未对齐，写入范围合法 | 写入器复制到对齐的临时缓冲区，保留到 I/O 完成 |
| 起始偏移未对齐 | 拒绝写入，包括尾块 |
| 长度未对齐，写入恰好结束于文件末尾 | 允许补零，结束时截断至声明长度 |
| 长度未对齐，后面还有其他数据或空洞 | 拒绝写入 |

例如，两个任务分别写入 `[0, 3 KiB)` 和 `[3 KiB, 8 KiB)`。逻辑范围没有重叠，但第一个任务补到 4 KiB 会覆盖第二个任务的前 1 KiB。写入器会拒绝这种内部边界。

调用方应在打开前确定布局。Packed Index 可以在自己预留的区域内显式补齐。必须逐字节拼接的 Legacy Index 如果存在未对齐的内部边界，整份文件选择 `BUFFERED`，沿用 [FileSource 的处理方式](../../../internal/core/src/storage/artifact/FileSource.cpp)。文件打开后不再切换模式。

## 调度与写入粒度

[LocalFileIOPool](../../../internal/core/src/storage/LocalFileIOPool.cpp) 管理阻塞文件操作的工作线程。专用线程池关闭时，阻塞任务使用共享加载执行器。原生 io_uring 复用现有的提交与完成线程。提交请求后，调用方必须等实际结果，不能在失败时换后端重放整批操作。尤其是第二次以 `O_TRUNC` 打开同一文件会清空已经写入的内容。

| 操作 | 线程池后端 | io_uring 后端 |
|---|---|---|
| `Open()` | 在调用线程打开文件 | 调用线程等待完成 |
| 独立的 `OpenAsync()` | 交给现有工作线程，执行前检查取消 | 协程等待打开结果 |
| `Write()` | 需要写盘时在调用线程执行 | 需要写盘时等待请求完成 |
| `WriteAsync()` | 能放入缓冲区时直接返回。需要写盘时整批交给工作线程，内部逐块写入 | 缓冲区需要刷新时才提交，逐块等待完成 |
| `WriteAtAsync()` | 在本地文件执行器执行实际写入 | 独立提交，不重叠的请求可以同时在途 |
| `FinishAsync()` | 尾块、截断、可选的数据同步和关闭在同一批次完成 | 写入、数据同步和关闭通过共享的 io_uring 提交，必要的截断仍同步执行 |

`RunLocalFileWriteAsync()` 在当前执行器、优先级和序号都匹配时直接执行嵌套的写入协程。同步入口在当前线程等待，不能再把阻塞操作提交到可能已被自己占用的唯一工作线程。mmap chunk 的外层已经负责调度，因此批次内部直接完成打开、分块写入和映射。文件删除等清理回调即使收到取消也要执行。

保留现有 **64 KiB** 顺序写缓冲区默认值。三条路径的调用粒度不同。

- [BitmapIndexLoader](../../../internal/core/src/index/scalar/bitmap/BitmapIndexLoader.cpp) 累积到 16 MiB 或最后一批时调用一次 `WriteAsync()`。从空缓冲区开始，恰好 16 MiB 的数据按默认容量拆成 256 块。线程池可以在一次批次调度中连续写完，io_uring 则逐块等待。256 次写入不等于 256 次操作系统线程切换。
- [普通索引分片](../../../internal/core/src/storage/AsyncIndexEntryReader.cpp) 默认按 16 MiB 切分，指定偏移写不经过顺序缓冲区。小文件、尾片和加密分片的实际长度可能不同。
- [mmap chunk](../../../internal/core/src/common/ChunkTarget.cpp) 每块最多 1 MiB。线程池后端在当前工作线程处理，io_uring 后端最多使用两个协程并发写入。

上述数量按未限速、无短写估算。如果实际负载出现吞吐瓶颈，再测量提交次数、协程恢复延迟和并发文件数，判断是否需要调整顺序写粒度。

### 其他项目如何选择后端

三个项目分别展示了不同层面的选择。下面引用固定版本的实现，便于核对具体分支。

- **libuv 1.51.0，区分同步调用和异步提交。** [`uv_fs_open`](https://github.com/libuv/libuv/blob/v1.51.0/src/unix/fs.c#L1889-L1903) 和 [`uv_fs_write`](https://github.com/libuv/libuv/blob/v1.51.0/src/unix/fs.c#L2084-L2114) 用回调区分调用方式。同步请求在当前线程执行。异步请求尝试由 io_uring 接收，未接收时由 [`POST`](https://github.com/libuv/libuv/blob/v1.51.0/src/unix/fs.c#L129-L145) 投递到线程池。[官方文档](https://docs.libuv.org/en/v1.x/fs.html)说明从 1.49 起默认使用线程池，Linux 上需要显式启用 io_uring。Milvus 可以借鉴这种职责划分，让调用者根据能否等待选择接口，让 I/O 层负责后端调度。
- **MariaDB 11.4.5，在初始化时选择实现。** InnoDB 在 [`os_aio_init`](https://github.com/MariaDB/server/blob/mariadb-11.4.5/storage/innobase/os/os0file.cc#L2980-L3021) 中处理 liburing 初始化失败。[线程池的统一提交接口](https://github.com/MariaDB/server/blob/mariadb-11.4.5/tpool/tpool.h#L218-L260) 将读写请求交给 [io_uring](https://github.com/MariaDB/server/blob/mariadb-11.4.5/tpool/aio_liburing.cc#L90-L108) 或[在线程池执行同步 I/O 的实现](https://github.com/MariaDB/server/blob/mariadb-11.4.5/tpool/aio_simulated.cc#L113-L150)。Milvus 保留按加载任务选定后端的方式，只在初始化时按现有规则回退，已提交的写入失败后不跨后端重放。
- **QEMU 10.2.0，在提交前检查 Direct I/O 对齐。** [`raw_co_prw`](https://github.com/qemu/qemu/blob/v10.2.0/block/file-posix.c#L2433-L2467) 会把不满足内存对齐要求的请求交给线程池处理，其他请求可走 io_uring 或 Linux AIO。切换执行方式不会自动解决两个写入范围共享一个对齐块的问题。Milvus 仍由写入器处理源地址对齐，由调用方在打开文件前确定分片布局。

## 生命周期与失败处理

1. 异步操作借用写入器和源数据。调用方必须保持二者有效，直到操作结束。追加完成时，部分数据可能仍在缓冲区里。
2. 失败或取消后停止提交新请求，等已经提交的 I/O 完成再释放资源。顺序块写入失败后，不能继续追加。指定偏移写入的调用方负责汇总所有分片的结果，只要一片失败就必须放弃该文件。
3. 所有写入成功后才调用 `Finish()` 或 `FinishAsync()`。顺序写入器刷新尾块，修正文件长度，按选项同步数据并关闭文件。只有关闭成功后才能再次取回同一个字节数。关闭已经执行时，即使返回错误也不能重试同一描述符。
4. 析构函数只做清理。临时文件由持有路径的对象发布或删除。取消或失败的文件不得发布。

### mmap 专用流程

普通指定偏移写入允许文件中有空洞，结束写入无法证明每个字节都已写入。[MmapChunkTarget](../../../internal/core/src/common/ChunkTarget.cpp) 负责把整个计划写完，再调用写入器的私有方法 `FinishAndMapAsync()` 映射原文件。

目标对象先拒绝零长度，再打开文件。它把 `ChunkWritePlan` 的剩余空间补零到声明长度，等待所有块写入成功，再释放序列化临时内存。补零可以填充预留空间，也意味着这一步无法发现调用方漏写的尾部数据。

`MmapChunkTarget::WriteChunkAsync()` 把计划拆成最多 1 MiB 的块。连续数据可以直接借用，跨片段或需要解码的块才调用 `CopyTo()` 组装。线程池路径在当前工作线程依次写入。实际使用 io_uring 且有多个块时，两个协程分别领取下一个未写的块。任何一个协程失败，都会通知另一个停止领取新块，等两边已提交的写入都结束后再报告错误。

每个写入循环独占一个 `PositionedFileWriter::WriteBatch`。它跨块保留限流等待计数，按需分配对齐缓冲区，组装数据和 Direct I/O 尾块补零共用这块内存。两块缓冲区合计最多 2 MiB，源数据和序列化元数据另计。

映射前用一次 `fstat` 核对原文件描述符的实际长度。长度不符时拒绝映射，避免访问文件末尾以外的页面触发 `SIGBUS`。这项检查不能防止其他进程在检查后截断文件。创建只读共享映射后再关闭文件。关闭失败时立即解除映射，成功后由目标对象持有映射，直到所有权转交给 chunk。

## 调用方

| 位置 | 写入方式 |
|---|---|
| [DiskFileManagerImpl](../../../internal/core/src/storage/DiskFileManagerImpl.cpp) 和 [FileSource](../../../internal/core/src/storage/artifact/FileSource.cpp) 的同步分支 | 顺序打开，依次追加，等待尾块完成后发布 |
| [BitmapIndexLoader](../../../internal/core/src/index/scalar/bitmap/BitmapIndexLoader.cpp) | 按偏移下载原始数据，转换后的冻结格式按批顺序写入第二个文件 |
| [SortedIndexLoader](../../../internal/core/src/index/scalar/sort/SortedIndexLoader.cpp) 和 Bitmap 的 mmap 准备阶段 | 先同步打开成功，再把临时文件的清理责任交给 `IndexFileTarget` |
| [IndexFileTarget](../../../internal/core/src/storage/IndexEntryTarget.cpp) 与 [IndexEntryReader](../../../internal/core/src/storage/IndexEntryReader.cpp) | 按声明的长度准备文件，异步写分片，等全部分片和校验成功后才结束写入 |
| [ChunkWriter](../../../internal/core/src/common/ChunkWriter.cpp) | 通过 `MmapChunkTarget` 写入完整计划并映射，缓冲写入按配置选择是否同步数据 |

## 验证范围

- 两种后端分别覆盖同步和异步调用。验证顺序写跨块拼接、空文件、未对齐源地址、尾块补零后的文件内容及返回长度。
- 验证指定偏移写乱序完成、合法空洞、越界、未对齐内部边界和零长度文件。并发写完成后逐字节核对结果。
- 注入短写、取消、写入失败、截断失败、数据同步失败及关闭失败。确认已提交的操作全部结束后才释放资源，失败文件不会发布。
- 用单工作线程验证同步调用不会等待排在自己后面的任务。人为延迟 pool 后端的打开操作，确认独立的 `OpenAsync()` 允许原执行线程继续处理其他任务。排队时取消打开，核对已有文件未被截断。
- 分别模拟 io_uring 初始化时不可用和写入提交后失败。前者按现有规则选择线程池，后者必须返回错误并完成清理。记录 16 MiB 顺序写的线程池派发次数，确认内部的 256 个块不会分别排队。
- 验证任意块写入失败或文件实际长度与声明长度不符时不会创建映射，成功映射时尾部预留空间为零，关闭失败时解除映射。核对 Bitmap、Packed Index 和 Legacy Index 的加载结果。
