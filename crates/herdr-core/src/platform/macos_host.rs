use super::AsyncRead;
use crate::orchestration::host_ipc::HostError;
use sha2::{Digest, Sha256};
use std::ffi::{CStr, c_char, c_void};
use std::os::fd::AsRawFd;
use std::ptr::null;

struct TrustAnchor {
    team_id: &'static CStr,
    certificate_sha256: [u8; 32],
    allowed_entitlements: &'static [&'static CStr],
}

// Production signing identity stays unset until the release Team ID, leaf
// certificate digest, and required entitlements are pinned at build time.
const HOST_IDENTITY: Option<TrustAnchor> = None;
const HOST_IDENTIFIER: &CStr = c"dev.torcho.app";
const CS_RUNTIME: i64 = 0x10000;
const CS_ADHOC: i64 = 0x2;
const CS_DEBUGGED: i64 = 0x10000000;
const SIGNING_AND_DYNAMIC_INFORMATION: u32 = (1 << 1) | (1 << 3);
type CfRef = *const c_void;

#[repr(C)]
#[derive(Clone, Copy)]
struct AuditToken([u32; 8]);

#[link(name = "CoreFoundation", kind = "framework")]
unsafe extern "C" {
    static kCFTypeDictionaryKeyCallBacks: c_void;
    static kCFTypeDictionaryValueCallBacks: c_void;
    fn CFRelease(value: CfRef);
    fn CFGetTypeID(value: CfRef) -> usize;
    fn CFEqual(left: CfRef, right: CfRef) -> u8;
    fn CFStringCreateWithCString(allocator: CfRef, value: *const c_char, encoding: u32) -> CfRef;
    fn CFDataCreate(allocator: CfRef, bytes: *const u8, count: isize) -> CfRef;
    fn CFDataGetLength(data: CfRef) -> isize;
    fn CFDataGetBytePtr(data: CfRef) -> *const u8;
    fn CFDictionaryCreate(
        allocator: CfRef,
        keys: *const CfRef,
        values: *const CfRef,
        count: isize,
        key_callbacks: CfRef,
        value_callbacks: CfRef,
    ) -> CfRef;
    fn CFDictionaryGetTypeID() -> usize;
    fn CFDictionaryGetCount(dictionary: CfRef) -> isize;
    fn CFDictionaryGetValue(dictionary: CfRef, key: CfRef) -> CfRef;
    fn CFBooleanGetTypeID() -> usize;
    fn CFBooleanGetValue(boolean: CfRef) -> u8;
    fn CFArrayGetCount(array: CfRef) -> isize;
    fn CFArrayGetValueAtIndex(array: CfRef, index: isize) -> CfRef;
    fn CFNumberGetValue(number: CfRef, kind: isize, value: *mut c_void) -> u8;
    fn CFURLGetFileSystemRepresentation(url: CfRef, resolve: u8, buffer: *mut u8, size: isize) -> u8;
}

#[link(name = "Security", kind = "framework")]
unsafe extern "C" {
    static kSecGuestAttributeAudit: CfRef;
    static kSecCodeInfoCertificates: CfRef;
    static kSecCodeInfoEntitlementsDict: CfRef;
    static kSecCodeInfoFlags: CfRef;
    static kSecCodeInfoIdentifier: CfRef;
    static kSecCodeInfoMainExecutable: CfRef;
    static kSecCodeInfoPList: CfRef;
    static kSecCodeInfoStatus: CfRef;
    static kSecCodeInfoTeamIdentifier: CfRef;
    fn SecCodeCopyGuestWithAttributes(host: CfRef, attributes: CfRef, flags: u32, code: *mut CfRef) -> i32;
    fn SecCodeCheckValidity(code: CfRef, flags: u32, requirement: CfRef) -> i32;
    fn SecCodeCopySigningInformation(code: CfRef, flags: u32, info: *mut CfRef) -> i32;
    fn SecRequirementCreateWithString(value: CfRef, flags: u32, requirement: *mut CfRef) -> i32;
    fn SecCertificateCopyData(certificate: CfRef) -> CfRef;
}

#[link(name = "bsm")]
unsafe extern "C" {
    fn audit_token_to_euid(token: AuditToken) -> libc::uid_t;
    fn audit_token_to_pid(token: AuditToken) -> libc::pid_t;
}

unsafe extern "C" {
    fn proc_pidpath_audittoken(token: *mut AuditToken, buffer: *mut c_void, size: u32) -> i32;
}

struct OwnedCf(CfRef);

impl OwnedCf {
    fn new(value: CfRef) -> Option<Self> {
        (!value.is_null()).then(|| Self(value))
    }

    fn string(value: &CStr) -> Option<Self> {
        Self::new(unsafe { CFStringCreateWithCString(null(), value.as_ptr(), 0x08000100) })
    }

    fn copy(copy: impl FnOnce(*mut CfRef) -> i32) -> Option<Self> {
        let mut value = null();
        let status = copy(&mut value);
        Self::new(value).filter(|_| status == 0)
    }
}

impl Drop for OwnedCf {
    fn drop(&mut self) {
        unsafe { CFRelease(self.0) };
    }
}

pub(super) fn authenticate(read: &AsyncRead) -> Result<(), HostError> {
    let anchor = HOST_IDENTITY
        .filter(|anchor| !anchor.team_id.to_bytes().is_empty())
        .ok_or_else(HostError::identity_unconfigured)?;
    match read {
        AsyncRead::Unix(stream) if verify(stream.as_ref().as_raw_fd(), &anchor).is_some() => Ok(()),
        _ => Err(HostError::new("host_identity_denied", "The socket peer is not the configured Torcho.app host")),
    }
}

fn check_entitlements(entitlements: CfRef, allowed: &[&CStr]) -> Option<()> {
    unsafe {
        if allowed.is_empty() {
            return (entitlements.is_null()
                || (CFGetTypeID(entitlements) == CFDictionaryGetTypeID() && CFDictionaryGetCount(entitlements) == 0))
                .then_some(());
        }
        if entitlements.is_null() || CFGetTypeID(entitlements) != CFDictionaryGetTypeID() {
            return None;
        }
        let mut matched = 0;
        for key in allowed {
            let key = OwnedCf::string(key)?;
            let value = CFDictionaryGetValue(entitlements, key.0);
            if value.is_null() || CFGetTypeID(value) != CFBooleanGetTypeID() || CFBooleanGetValue(value) == 0 {
                return None;
            }
            matched += 1;
        }
        (CFDictionaryGetCount(entitlements) == matched).then_some(())
    }
}

fn verify(fd: std::os::fd::RawFd, anchor: &TrustAnchor) -> Option<()> {
    let mut token = AuditToken([0; 8]);
    let mut length = size_of_val(&token) as libc::socklen_t;
    let mut path = [0u8; 4096];
    unsafe {
        if libc::getsockopt(fd, libc::SOL_LOCAL, libc::LOCAL_PEERTOKEN, (&raw mut token).cast(), &mut length) != 0
            || length as usize != size_of_val(&token)
            || audit_token_to_pid(token) <= 0
            || audit_token_to_euid(token) != libc::geteuid()
            || proc_pidpath_audittoken(&mut token, path.as_mut_ptr().cast(), path.len() as u32) <= 0
        {
            return None;
        }
        let audit = OwnedCf::new(CFDataCreate(null(), token.0.as_ptr().cast(), length as isize))?;
        let attributes = OwnedCf::new(CFDictionaryCreate(
            null(),
            &kSecGuestAttributeAudit,
            &audit.0,
            1,
            &raw const kCFTypeDictionaryKeyCallBacks,
            &raw const kCFTypeDictionaryValueCallBacks,
        ))?;
        let code = OwnedCf::copy(|out| SecCodeCopyGuestWithAttributes(null(), attributes.0, 0, out))?;
        let requirement = OwnedCf::string(c"identifier \"dev.torcho.app\" and anchor apple generic and certificate leaf[field.1.2.840.113635.100.6.1.13] exists")?;
        let requirement = OwnedCf::copy(|out| SecRequirementCreateWithString(requirement.0, 0, out))?;
        if SecCodeCheckValidity(code.0, 0, requirement.0) != 0 {
            return None;
        }
        let info = OwnedCf::copy(|out| SecCodeCopySigningInformation(code.0, SIGNING_AND_DYNAMIC_INFORMATION, out))?;
        let get = |key| CFDictionaryGetValue(info.0, key);
        let matches = |value: CfRef, expected: &CStr| {
            !value.is_null() && OwnedCf::string(expected).is_some_and(|text| CFEqual(value, text.0) != 0)
        };
        let number = |key| {
            let value = get(key);
            let mut bits = 0i64;
            (!value.is_null() && CFNumberGetValue(value, 4, (&raw mut bits).cast()) != 0).then_some(bits)
        };
        if !matches(get(kSecCodeInfoIdentifier), HOST_IDENTIFIER)
            || !matches(get(kSecCodeInfoTeamIdentifier), anchor.team_id)
            || number(kSecCodeInfoFlags)? & (CS_RUNTIME | CS_ADHOC) != CS_RUNTIME
            || number(kSecCodeInfoStatus)? & CS_DEBUGGED != 0
        {
            return None;
        }
        let plist = get(kSecCodeInfoPList);
        let bundle_key = OwnedCf::string(c"CFBundleIdentifier")?;
        if plist.is_null() || !matches(CFDictionaryGetValue(plist, bundle_key.0), HOST_IDENTIFIER) {
            return None;
        }
        let mut signed_path = [0u8; 4096];
        let url = get(kSecCodeInfoMainExecutable);
        if url.is_null()
            || CFURLGetFileSystemRepresentation(url, 1, signed_path.as_mut_ptr(), signed_path.len() as isize) == 0
            || CStr::from_bytes_until_nul(&path).ok()? != CStr::from_bytes_until_nul(&signed_path).ok()?
        {
            return None;
        }
        let certificates = get(kSecCodeInfoCertificates);
        if certificates.is_null() || CFArrayGetCount(certificates) == 0 {
            return None;
        }
        let leaf = OwnedCf::new(SecCertificateCopyData(CFArrayGetValueAtIndex(certificates, 0)))?;
        let count = usize::try_from(CFDataGetLength(leaf.0)).ok()?;
        if count == 0
            || <[u8; 32]>::from(Sha256::digest(std::slice::from_raw_parts(CFDataGetBytePtr(leaf.0), count)))
                != anchor.certificate_sha256
        {
            return None;
        }
        check_entitlements(get(kSecCodeInfoEntitlementsDict), anchor.allowed_entitlements)
    }
}
