#pragma once
#include "CrustaceanFlow.h"
#include <memory>

struct CrustaceanWatchBook;

extern "C" {
CrustaceanWatchBook* crustacean_storage_watch_book_open();
void crustacean_storage_watch_book_close(CrustaceanWatchBook*);
}

struct CrustaceanWatchBookClose {
	void operator()(CrustaceanWatchBook* book) const { crustacean_storage_watch_book_close(book); }
};
typedef std::unique_ptr<CrustaceanWatchBook, CrustaceanWatchBookClose> CrustaceanOwnWatchBook;
