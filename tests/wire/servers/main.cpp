#include "../harness.h"
#include "areas.h"

namespace {

struct Area {
	char const* name;
	void (*perform)();
};

constexpr Area areas[] = {
	{ "coordination/", coordination }, { "sequencing/", sequencing },     { "logs/", logs },
	{ "storage/", storage },           { "workers/", workers },           { "recruitment/", recruitment },
	{ "database/", database },         { "distribution/", distribution }, { "rates/", rates },
	{ "configuration/", configuration }, { "encryption/", encryption },   { "blobs/", blobs },
	{ "restore/", restoring },         { "testing/", testing },           { "lineage/", lineage },
	{ "remote/", remote },             { "clients/", clients },
};

}

int main(int argc, char** argv) {
	return perform_during_delivery(argc, argv, [] {
		for (Area const& each : areas) {
			area = each.name;
			each.perform();
		}
	});
}
