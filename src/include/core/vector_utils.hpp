#ifndef OPENIVM_VECTOR_UTILS_HPP
#define OPENIVM_VECTOR_UTILS_HPP

#include "duckdb.hpp"

namespace duckdb {

template <class T, class U>
bool VectorContains(const vector<T> &entries, const U &entry) {
	return std::find(entries.begin(), entries.end(), entry) != entries.end();
}

template <class T>
void AddUnique(vector<T> &entries, T entry) {
	if (!VectorContains(entries, entry)) {
		entries.push_back(std::move(entry));
	}
}

inline bool ContainsCI(const vector<string> &values, const string &candidate) {
	return std::any_of(values.begin(), values.end(),
	                   [&](const string &value) { return StringUtil::CIEquals(value, candidate); });
}

// Append a non-empty candidate unless an entry already matches it case-insensitively.
inline void AddUniqueCI(vector<string> &values, const string &candidate) {
	if (!candidate.empty() && !ContainsCI(values, candidate)) {
		values.push_back(candidate);
	}
}

} // namespace duckdb

#endif // OPENIVM_VECTOR_UTILS_HPP
