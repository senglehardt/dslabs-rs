use serde::{Deserialize, Serialize};

/// An opaque identifier that uniquely identifies a [`Node`] in the system.
///
/// Addresses support a hierarchical sub-address scheme using colon (`:`) as
/// separator. For example, `Address::new("s1").sub_address("replica")` produces
/// `Address("s1:replica")`.
///
/// `Address` is designed to be cheap to clone and safe to use as keys in both
/// `HashMap` and `BTreeMap`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, PartialOrd, Ord)]
pub struct Address(String);

impl Address {
    /// Create a new address from any string-like value.
    pub fn new(s: impl Into<String>) -> Self {
        Address(s.into())
    }

    /// Create a sub-address by appending `":name"` to this address.
    ///
    /// # Examples
    /// ```
    /// # use framework::Address;
    /// let parent = Address::new("s1");
    /// let child = parent.sub_address("replica");
    /// assert_eq!(child, Address::new("s1:replica"));
    /// ```
    pub fn sub_address(&self, name: impl Into<String>) -> Address {
        Address(format!("{}:{}", self.0, name.into()))
    }

    /// Returns `true` if this address is a strict sub-address of `parent`.
    ///
    /// An address is a sub-address of `parent` if it starts with `parent`
    /// followed by a colon. An address is **not** a sub-address of itself.
    ///
    /// # Examples
    /// ```
    /// # use framework::Address;
    /// let parent = Address::new("s1");
    /// let child = Address::new("s1:replica");
    /// assert!(child.is_sub_address_of(&parent));
    /// assert!(!parent.is_sub_address_of(&parent));
    /// ```
    pub fn is_sub_address_of(&self, parent: &Address) -> bool {
        self.0.starts_with(&format!("{}:", parent.0))
    }

    /// Returns the root address (the first component before any colon).
    ///
    /// If the address has no colon, returns a clone of itself.
    ///
    /// # Examples
    /// ```
    /// # use framework::Address;
    /// assert_eq!(Address::new("s1:replica").root(), Address::new("s1"));
    /// assert_eq!(Address::new("s1").root(), Address::new("s1"));
    /// ```
    pub fn root(&self) -> Address {
        match self.0.split_once(':') {
            Some((root, _)) => Address(root.to_string()),
            None => self.clone(),
        }
    }

    /// Returns the string representation of this address.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl std::fmt::Display for Address {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sub_address_construction() {
        let parent = Address::new("s1");
        let child = parent.sub_address("replica");
        assert_eq!(child, Address::new("s1:replica"));
    }

    #[test]
    fn is_sub_address_of_true() {
        let parent = Address::new("s1");
        let child = Address::new("s1:replica");
        assert!(child.is_sub_address_of(&parent));
    }

    #[test]
    fn is_sub_address_of_false_same() {
        let addr = Address::new("s1");
        assert!(!addr.is_sub_address_of(&addr));
    }

    #[test]
    fn is_sub_address_of_false_unrelated() {
        let a = Address::new("s1");
        let b = Address::new("s2");
        assert!(!a.is_sub_address_of(&b));
        assert!(!b.is_sub_address_of(&a));
    }

    #[test]
    fn root_of_sub_address() {
        let addr = Address::new("s1:replica");
        assert_eq!(addr.root(), Address::new("s1"));
    }

    #[test]
    fn root_of_root() {
        let addr = Address::new("s1");
        assert_eq!(addr.root(), Address::new("s1"));
    }

    #[test]
    fn nested_sub_address() {
        let root = Address::new("s1");
        let child = root.sub_address("replica");
        let grandchild = child.sub_address("log");
        assert_eq!(grandchild, Address::new("s1:replica:log"));
        assert!(grandchild.is_sub_address_of(&child));
        assert!(grandchild.is_sub_address_of(&root));
        assert!(!root.is_sub_address_of(&grandchild));
    }

    #[test]
    fn root_of_deeply_nested() {
        let addr = Address::new("s1:replica:log");
        assert_eq!(addr.root(), Address::new("s1"));
    }

    #[test]
    fn display_impl() {
        let addr = Address::new("s1:replica");
        assert_eq!(format!("{}", addr), "s1:replica");
    }

    #[test]
    fn as_str_returns_inner() {
        let addr = Address::new("s1:replica");
        assert_eq!(addr.as_str(), "s1:replica");
    }

    #[test]
    fn ordering_is_lexicographic() {
        let a = Address::new("a");
        let b = Address::new("b");
        assert!(a < b);
    }

    #[test]
    fn hash_consistency() {
        use std::collections::HashSet;
        let mut set = HashSet::new();
        set.insert(Address::new("s1"));
        set.insert(Address::new("s1"));
        assert_eq!(set.len(), 1);
    }

    #[test]
    fn prefix_collision_avoidance() {
        // "s10" should NOT be considered a sub-address of "s1"
        let parent = Address::new("s1");
        let not_child = Address::new("s10");
        assert!(!not_child.is_sub_address_of(&parent));
    }
}
