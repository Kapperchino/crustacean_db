#pragma once
#include "CrustaceanAttempt.h"
#include "CrustaceanBytes.h"

class IAsyncFile;
struct CrustaceanDraft;

struct CrustaceanReadAhead {
	int64_t blocks, reads, cached;
};

extern "C" {
CrustaceanDraft* crustacean_folder_draft_start(uint64_t file, CrustaceanKey path, int64_t blockBytes);
void crustacean_folder_draft_drop(CrustaceanDraft*);
int64_t crustacean_folder_draft_bytes(const CrustaceanDraft*);
uint64_t crustacean_folder_draft_append(const CrustaceanDraft*, CrustaceanKey contents, CrustaceanCompletion);
uint64_t crustacean_folder_draft_finish(const CrustaceanDraft*, CrustaceanCompletion);
int32_t crustacean_folder_lists(CrustaceanKey path);
int64_t crustacean_folder_simulated_block(CrustaceanKey path);
CrustaceanReadAhead crustacean_folder_simulated_read_ahead();
}
