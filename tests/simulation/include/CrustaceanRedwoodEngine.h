#pragma once

struct CrustaceanRedwoodEngine : NonCopyable {
	CrustaceanRedwoodEngine(KeyValueStoreRedwood* self, bool dispose) : self(self), dispose(dispose) {}

	KeyValueStoreRedwood* const self;
	const bool dispose;

	void reportStart() const { TraceEvent(SevInfo, "RedwoodInit").detail("FilePrefix", self->m_filename); }
	Future<Void> open() const { return self->m_tree->init(); }
	void adopt() const {
		const Version committed = self->m_tree->getLastCommittedVersion();
		TraceEvent(SevInfo, "RedwoodInitComplete").detail("Filename", self->m_filename).detail("Version", committed);
		self->m_nextCommitVersion = committed + 1;
	}

	void begin() const {
		TraceEvent(SevInfo, "RedwoodShutdown").detail("Filename", self->m_filename).detail("Dispose", dispose);
		g_redwoodMetrics.ioLock = nullptr;
	}
	bool isInspectionDue() const { return g_network->isSimulated() && dispose && BUGGIFY; }
	Future<Void> lastCommit() const { return ready(self->m_lastCommit); }
	void forgetCommit() const { self->m_lastCommit = Void(); }
	bool hasFailed() const { return self->getErrorNoDelay().isReady(); }
	Future<Void> clearAndAudit() const { return self->m_tree->clearAllAndCheckSanity(); }
	void dismissUsers() const {
		if (self->m_errorPromise.canBeSet()) {
			self->m_errorPromise.sendError(actor_cancelled());
		}
		self->m_init.cancel();
	}
	Future<Void> closeTree() const {
		const Future<Void> closed = self->m_tree->onClosed();
		if (dispose) {
			self->m_tree->dispose();
		} else {
			self->m_tree->close();
		}
		return closed;
	}
	void finish() const {
		const Promise<Void> closed = self->m_closed;
		TraceEvent(SevInfo, "RedwoodShutdownComplete").detail("Filename", self->m_filename).detail("Dispose", dispose);
		delete self;
		closed.send(Void());
	}
};

extern "C" {
uint64_t crustacean_redwood_engine_open(CrustaceanRedwoodEngine*, CrustaceanCompletion);
void crustacean_redwood_engine_retire(CrustaceanRedwoodEngine*);

void crustacean_redwood_engine_drop(CrustaceanRedwoodEngine* engine) {
	delete engine;
}
void crustacean_redwood_engine_report_start(CrustaceanRedwoodEngine* engine) {
	engine->reportStart();
}
CrustaceanOperation* crustacean_redwood_engine_open_tree(CrustaceanRedwoodEngine* engine) {
	return awaited(engine->open());
}
void crustacean_redwood_engine_adopt(CrustaceanRedwoodEngine* engine) {
	engine->adopt();
}
void crustacean_redwood_engine_begin(CrustaceanRedwoodEngine* engine) {
	engine->begin();
}
int32_t crustacean_redwood_engine_is_inspection_due(CrustaceanRedwoodEngine* engine) {
	return engine->isInspectionDue();
}
CrustaceanOperation* crustacean_redwood_engine_last_commit(CrustaceanRedwoodEngine* engine) {
	return awaited(engine->lastCommit());
}
void crustacean_redwood_engine_forget_commit(CrustaceanRedwoodEngine* engine) {
	engine->forgetCommit();
}
int32_t crustacean_redwood_engine_has_failed(CrustaceanRedwoodEngine* engine) {
	return engine->hasFailed();
}
CrustaceanOperation* crustacean_redwood_engine_clear_and_audit(CrustaceanRedwoodEngine* engine) {
	return awaited(engine->clearAndAudit());
}
void crustacean_redwood_engine_dismiss_users(CrustaceanRedwoodEngine* engine) {
	engine->dismissUsers();
}
CrustaceanOperation* crustacean_redwood_engine_close_tree(CrustaceanRedwoodEngine* engine) {
	return awaited(engine->closeTree());
}
void crustacean_redwood_engine_finish(CrustaceanRedwoodEngine* engine) {
	engine->finish();
}
}

Future<Void> KeyValueStoreRedwood::init_impl(KeyValueStoreRedwood* self) {
	return CrustaceanActor<Void>::run([&](CrustaceanCompletion completion) {
		return crustacean_redwood_engine_open(new CrustaceanRedwoodEngine(self, false), completion);
	});
}
void KeyValueStoreRedwood::shutdown(KeyValueStoreRedwood* self, bool dispose) {
	crustacean_redwood_engine_retire(new CrustaceanRedwoodEngine(self, dispose));
}
