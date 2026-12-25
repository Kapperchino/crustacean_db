#include "CrustaceanParcel.h"

uint64_t encode(const CrustaceanScanParcel& parcel) {
	return reinterpret_cast<uint64_t>(new CrustaceanScanParcel(parcel));
}

extern "C" {

const void* crustacean_scan_parcel_contents(const CrustaceanScanParcel* parcel) {
	return parcel->contents.get();
}
void crustacean_scan_parcel_drop(CrustaceanScanParcel* parcel) {
	delete parcel;
}
}
