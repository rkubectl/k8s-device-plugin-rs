//! Validated identities used by DRA. Values are preserved byte-for-byte.
//!
//! ```
//! use k8s_device_plugin_dra_core::PoolName;
//!
//! let pool: PoolName = "pool/example".parse().unwrap();
//! let borrowed: &str = &pool;
//! assert_eq!(borrowed, "pool/example");
//! assert_eq!(pool, "pool/example".parse().unwrap());
//! ```
//!
//! ```compile_fail
//! use k8s_device_plugin_dra_core::{DeviceName, PoolName};
//! let pool: PoolName = "pool".parse().unwrap();
//! let _: DeviceName = pool;
//! ```
//! ```compile_fail
//! use k8s_device_plugin_dra_core::DeviceName;
//! let _ = DeviceName("unchecked".to_string());
//! ```
//! ```compile_fail
//! use k8s_device_plugin_dra_core::DeviceName;
//! let mut name: DeviceName = "card-0".parse().unwrap();
//! name.as_str().push_str("invalid");
//! ```
use std::borrow::Borrow;
use std::fmt;
use std::ops;
use std::str::FromStr;

use serde::Deserialize;
use serde::Serialize;

fn dns_component(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && value.as_bytes()[0].is_ascii_alphanumeric()
        && value.as_bytes()[value.len() - 1].is_ascii_alphanumeric()
}

fn dns_label(value: &str) -> bool {
    value.len() <= 63 && dns_component(value)
}

fn dns_subdomain(value: &str, limit: usize) -> bool {
    !value.is_empty() && value.len() <= limit && value.split('.').all(dns_component)
}

macro_rules! identity {
    ($name:ident, $error:ident, $description:literal, $validate:expr) => {
        #[doc = $description]
        #[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(try_from = "String", into = "String")]
        pub struct $name(String);

        #[doc = concat!("Invalid ", stringify!($name), ".")]
        #[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
        #[error("invalid {} {value:?}: {}", stringify!($name), $description)]
        pub struct $error {
            /// The rejected, unmodified input.
            pub value: String,
        }

        impl $name {
            #[must_use]
            pub fn as_str(&self) -> &str {
                &self.0
            }

            #[must_use]
            pub fn into_string(self) -> String {
                self.0
            }
        }

        impl TryFrom<String> for $name {
            type Error = $error;

            fn try_from(value: String) -> Result<Self, Self::Error> {
                if ($validate)(&value) {
                    Ok(Self(value))
                } else {
                    Err($error { value })
                }
            }
        }

        impl TryFrom<&str> for $name {
            type Error = $error;

            fn try_from(value: &str) -> Result<Self, Self::Error> {
                Self::try_from(value.to_owned())
            }
        }

        impl FromStr for $name {
            type Err = $error;

            fn from_str(value: &str) -> Result<Self, Self::Err> {
                Self::try_from(value)
            }
        }

        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.0
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl Borrow<str> for $name {
            fn borrow(&self) -> &str {
                self.as_str()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.as_str().fmt(f)
            }
        }

        impl ops::Deref for $name {
            type Target = str;

            fn deref(&self) -> &Self::Target {
                &self.0
            }
        }
    };
}

// https://github.com/kubernetes/kubernetes/blob/v1.36.1/pkg/apis/resource/validation/validation.go
// https://github.com/kubernetes/kubernetes/blob/v1.37.0/pkg/apis/resource/validation/validation.go
// Kubernetes v1.36.1 and v1.37.0 resource validation use DNS1123 labels
// for device and counter names; ResourcePool allows slash-separated DNS
// subdomains. DNS1123 subdomain validation bounds the complete value, not
// individual components. Actual DNS labels keep their 63-byte limit.
identity!(
    DriverName,
    DriverNameError,
    "DNS subdomain of at most 63 bytes",
    |s: &str| dns_subdomain(s, 63)
);
identity!(
    NamespaceName,
    NamespaceNameError,
    "namespace DNS label of at most 63 bytes",
    dns_label
);
identity!(
    NodeName,
    NodeNameError,
    "DNS subdomain of at most 253 bytes",
    |s: &str| dns_subdomain(s, 253)
);
identity!(
    PoolName,
    PoolNameError,
    "slash-separated DNS subdomains of at most 253 bytes",
    |s: &str| !s.is_empty() && s.len() <= 253 && s.split('/').all(|part| dns_subdomain(part, 253))
);
identity!(
    DeviceName,
    DeviceNameError,
    "DNS label of at most 63 bytes",
    dns_label
);
identity!(
    CounterSetName,
    CounterSetNameError,
    "DNS label of at most 63 bytes",
    dns_label
);
identity!(
    CounterName,
    CounterNameError,
    "DNS label of at most 63 bytes",
    dns_label
);

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json as json;

    use super::*;

    #[test]
    fn try_from_infers_the_borrowed_string_type() {
        let value = String::from("pool/example");
        let pool = PoolName::try_from(value.borrow()).unwrap();
        assert_eq!(pool.as_str(), value);
    }

    #[test]
    fn dns_label_identity_boundaries() {
        for valid in ["a", "0", "a-0", &"a".repeat(63)] {
            assert!(valid.parse::<NamespaceName>().is_ok());
            assert!(valid.parse::<DeviceName>().is_ok());
            assert!(valid.parse::<CounterName>().is_ok());
            assert!(valid.parse::<CounterSetName>().is_ok());
        }
        for invalid in [
            "",
            "-a",
            "a-",
            "A",
            "a.b",
            "a_b",
            "a\0b",
            "é",
            &"a".repeat(64),
        ] {
            assert!(invalid.parse::<DeviceName>().is_err());
            assert!(invalid.parse::<NamespaceName>().is_err());
            assert!(invalid.parse::<CounterName>().is_err());
            assert!(invalid.parse::<CounterSetName>().is_err());
        }
    }

    #[test]
    fn subdomain_and_pool_boundaries() {
        assert!("a".repeat(63).parse::<DriverName>().is_ok());
        assert!("a".repeat(64).parse::<DriverName>().is_err());
        let max = [
            "a".repeat(63),
            "b".repeat(63),
            "c".repeat(63),
            "d".repeat(61),
        ]
        .join(".");
        assert_eq!(max.len(), 253);
        assert!(max.parse::<NodeName>().is_ok());
        assert!(max.parse::<PoolName>().is_ok());
        assert!(format!("{max}x").parse::<PoolName>().is_err());
        assert!(format!("{max}x").parse::<NodeName>().is_err());
        for len in [63, 64, 253] {
            let long_component = "a".repeat(len);
            assert_eq!(
                long_component.parse::<NodeName>().unwrap().as_str(),
                long_component
            );
            assert_eq!(
                long_component.parse::<PoolName>().unwrap().as_str(),
                long_component
            );
        }
        assert!("a".repeat(254).parse::<NodeName>().is_err());
        assert!("a".repeat(254).parse::<PoolName>().is_err());
        let nested = format!("pool/{}", "a".repeat(64));
        assert_eq!(nested.parse::<PoolName>().unwrap().as_str(), nested);
        let nested_max = format!("pool/{}", "a".repeat(248));
        assert_eq!(nested_max.len(), 253);
        assert!(nested_max.parse::<PoolName>().is_ok());
        assert!(format!("{nested_max}a").parse::<PoolName>().is_err());
        assert!("pool.example/tenant-a.example".parse::<PoolName>().is_ok());
        for invalid in [
            "",
            ".",
            "..",
            "a..b",
            "a/b",
            "UPPER.example",
            "a-",
            "-a",
            "a\0b",
            "é",
        ] {
            assert!(invalid.parse::<DriverName>().is_err(), "{invalid:?}");
            assert!(invalid.parse::<NodeName>().is_err(), "{invalid:?}");
        }
        for invalid in [
            "",
            "/pool",
            "pool/",
            "pool//a",
            "pool/..",
            "pool/UPPER",
            "pool/a\0b",
            "pool/é",
        ] {
            assert!(invalid.parse::<PoolName>().is_err(), "{invalid:?}");
        }
    }

    #[test]
    fn serde_checks_and_preserves_string_values_and_keys() {
        let name = json::from_str::<DeviceName>("\"card-0\"").unwrap();
        assert_eq!(json::to_string(&name).unwrap(), "\"card-0\"");
        assert!(json::from_str::<DeviceName>("\"INVALID\"").is_err());
        assert!(json::from_str::<DriverName>("\"INVALID\"").is_err());
        assert!(json::from_str::<NodeName>("\"INVALID\"").is_err());
        assert!(json::from_str::<PoolName>("\"bad//pool\"").is_err());
        assert!(json::from_str::<CounterName>("\"INVALID\"").is_err());
        assert!(json::from_str::<CounterSetName>("\"INVALID\"").is_err());
        let long = "x".repeat(253);
        let encoded = json::to_string(&long).unwrap();
        let node = json::from_str::<NodeName>(&encoded).unwrap();
        let pool = json::from_str::<PoolName>(&encoded).unwrap();
        assert_eq!(json::to_string(&node).unwrap(), encoded);
        assert_eq!(json::to_string(&pool).unwrap(), encoded);
        let map = BTreeMap::from([(name, 1)]);
        assert_eq!(map.get("card-0"), Some(&1));
        assert_eq!(json::to_string(&map).unwrap(), "{\"card-0\":1}");
        assert!(json::from_str::<BTreeMap<DeviceName, i32>>("{\"bad.name\":1}").is_err());
    }
}
