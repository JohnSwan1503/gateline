//! One value on a cache line of its own.

/// `T`, padded and aligned to the cache line of the target, so neighbours that different
/// threads write do not share a line. Costs the padding.
///
/// The line is a compile-time property of the target, so it is picked by architecture, with
/// the table `crossbeam` uses: 128 bytes where the line is 128 or the hardware prefetches
/// lines in pairs (x86_64, aarch64, powerpc64), 256 on s390x, 32 on the small ARM, MIPS and
/// SPARC targets, and 64 everywhere else.
#[cfg_attr(
    any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "arm64ec",
        target_arch = "powerpc64",
    ),
    repr(align(128))
)]
#[cfg_attr(
    any(
        target_arch = "arm",
        target_arch = "mips",
        target_arch = "mips32r6",
        target_arch = "mips64",
        target_arch = "mips64r6",
        target_arch = "sparc",
        target_arch = "hexagon",
    ),
    repr(align(32))
)]
#[cfg_attr(target_arch = "m68k", repr(align(16)))]
#[cfg_attr(target_arch = "s390x", repr(align(256)))]
#[cfg_attr(
    not(any(
        target_arch = "x86_64",
        target_arch = "aarch64",
        target_arch = "arm64ec",
        target_arch = "powerpc64",
        target_arch = "arm",
        target_arch = "mips",
        target_arch = "mips32r6",
        target_arch = "mips64",
        target_arch = "mips64r6",
        target_arch = "sparc",
        target_arch = "hexagon",
        target_arch = "m68k",
        target_arch = "s390x",
    )),
    repr(align(64))
)]
pub(crate) struct CachePadded<T>(pub(crate) T);

impl<T> core::ops::Deref for CachePadded<T> {
    type Target = T;

    #[inline(always)]
    fn deref(&self) -> &T {
        &self.0
    }
}

#[cfg(test)]
impl<T> CachePadded<T> {
    /// The cache line this target pads to, in bytes.
    pub(crate) const SIZE: usize = align_of::<CachePadded<()>>();
}

#[cfg(all(test, not(loom)))]
mod tests {
    use super::*;

    #[test]
    fn a_cache_padded_value_is_one_cache_line() {
        assert_eq!(size_of::<CachePadded<u8>>(), CachePadded::<u8>::SIZE);
        assert_eq!(size_of::<CachePadded<u64>>(), CachePadded::<u64>::SIZE);
        assert_eq!(align_of::<CachePadded<u8>>(), CachePadded::<u8>::SIZE);
        assert!(CachePadded::<u8>::SIZE.is_power_of_two() && CachePadded::<u8>::SIZE >= 16);
        #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
        assert_eq!(
            CachePadded::<u8>::SIZE,
            128,
            "paired prefetch, or a 128-byte line"
        );
    }
}
