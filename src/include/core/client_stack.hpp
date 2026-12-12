#pragma once

#include "duckdb/common/exception.hpp"

#include <exception>
#include <functional>

#if !defined(DUCKDB_NO_THREADS) && !defined(_WIN32) && !defined(__EMSCRIPTEN__)
#define OPENIVM_CLIENT_STACK_THREAD
#include <cstring>
#include <pthread.h>
#include <sys/resource.h>
#include <unistd.h>
#endif

namespace duckdb {

#ifdef OPENIVM_CLIENT_STACK_THREAD
struct ClientStackJob {
	const std::function<void()> &work;
	std::exception_ptr error;
};

inline void *RunClientStackJob(void *argument) {
	auto &job = *static_cast<ClientStackJob *>(argument);
	try {
		job.work();
	} catch (...) {
		job.error = std::current_exception();
	}
	return nullptr;
}
#endif

// The binder recurses once per expression level, so deep view SQL needs the stack DuckDB binds with on
// the client thread. Pipeline tasks and OpenIVM's own threads can run with far less (512 KB on macOS),
// so work that binds there runs here: to completion, on a thread with the client thread's stack size,
// rethrowing its exception, or not at all if that thread cannot start. Windows gives every thread 1 MB,
// the client thread included, and wasm or thread-less builds have no threads, so those run it inline.
inline void RunWithClientStack(const std::function<void()> &work) {
#ifdef OPENIVM_CLIENT_STACK_THREAD
	size_t stack_size = 8 * 1024 * 1024;
	rlimit limit;
	if (getrlimit(RLIMIT_STACK, &limit) == 0 && limit.rlim_cur != RLIM_INFINITY && limit.rlim_cur > stack_size) {
		stack_size = limit.rlim_cur;
	}
	auto page_size = static_cast<size_t>(sysconf(_SC_PAGESIZE));
	stack_size = (stack_size + page_size - 1) / page_size * page_size;
	ClientStackJob job {work, nullptr};
	pthread_attr_t attributes;
	auto result = pthread_attr_init(&attributes);
	if (result == 0) {
		pthread_t thread;
		result = pthread_attr_setstacksize(&attributes, stack_size);
		if (result == 0) {
			result = pthread_create(&thread, &attributes, RunClientStackJob, &job);
		}
		pthread_attr_destroy(&attributes);
		if (result == 0) {
			pthread_join(thread, nullptr);
			if (job.error) {
				std::rethrow_exception(job.error);
			}
			return;
		}
	}
	// Binding on the current stack instead could overflow it and take the process down.
	throw IOException("OpenIVM could not start a thread with a %llu-byte stack to bind on: %s",
	                  static_cast<unsigned long long>(stack_size), strerror(result));
#else
	work();
#endif
}

} // namespace duckdb
