// kvstore_server uses libco's explicit FdWatcher / CoCond / ThreadWorker APIs
// without global syscall interposition (co_hook_sys_call.cpp). Avoiding
// co_hook_sys_call.cpp prevents its fcntl() hook from rejecting macOS
// F_FULLFSYNC calls made by RocksDB (see DECISIONS.md#D004).
namespace co {
void co_cleanup_sys_envs(void* /*envs*/) {}
}  // namespace co
