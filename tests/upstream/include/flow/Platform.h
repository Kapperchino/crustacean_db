#pragma once

#include <filesystem>
#include <string>
#include <vector>

namespace platform {
inline std::vector<std::string> listFiles(const std::string& directory) {
	std::vector<std::string> names;
	for (const auto& entry : std::filesystem::directory_iterator(directory)) {
		names.push_back(entry.path().filename().string());
	}
	return names;
}
}
