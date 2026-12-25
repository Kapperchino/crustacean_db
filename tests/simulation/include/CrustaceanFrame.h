#pragma once
#include "CrustaceanPlacement.h"

extern "C" void crustacean_frame_header(uint32_t subsequence,
                                        CrustaceanTags,
                                        size_t messageLength,
                                        void* context,
                                        void (*write)(void* context, const uint8_t* header, size_t length));

template <class Write>
void crustaceanFrameHeader(uint32_t subsequence, std::vector<Tag> const& tags, size_t messageLength, Write&& write) {
	crustacean_frame_header(
	    subsequence,
	    { tags.data(), tags.size() },
	    messageLength,
	    &write,
	    [](void* write, const uint8_t* header, size_t length) {
		    (*static_cast<std::remove_reference_t<Write>*>(write))(StringRef(header, length));
	    });
}
