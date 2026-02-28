//! A synchronous client bridge for injecting messages and receiving results.
//!
//! [`ClientBridge`] registers an address on the [`Network`] and provides a
//! simple send/receive interface for external callers (e.g., test harnesses)
//! to interact with running nodes. No `async/await` — uses `std::sync::mpsc`.

use std::sync::mpsc;
use std::time::Duration;

use framework::Address;

use crate::network::{Delivery, Network};

/// A synchronous bridge that lets external code send messages into the network
/// and receive responses directed to a registered address.
///
/// # Example
/// ```ignore
/// let net = Network::new();
/// let bridge = ClientBridge::new(net.clone(), Address::new("client1"));
/// net.send(Address::new("server"), Address::new("client1"), payload);
/// let response = bridge.recv_timeout(Duration::from_secs(1));
/// ```
pub struct ClientBridge {
    network: Network,
    my_addr: Address,
    result_rx: mpsc::Receiver<Delivery>,
}

impl ClientBridge {
    /// Create a new bridge, registering `addr` on the given network.
    ///
    /// # Panics
    /// Panics if `addr` is already registered on the network.
    pub fn new(network: Network, addr: Address) -> Self {
        let rx = network.register(addr.clone());
        ClientBridge {
            network,
            my_addr: addr,
            result_rx: rx,
        }
    }

    /// The address this bridge is registered at.
    pub fn addr(&self) -> &Address {
        &self.my_addr
    }

    /// Send a message through the network, appearing to come from this bridge's address.
    pub fn send(&self, to: Address, msg_json: String) {
        self.network.send(self.my_addr.clone(), to, msg_json);
    }

    /// Block until a delivery arrives for this bridge, or until `timeout` elapses.
    ///
    /// Returns `Some(json)` if a `Message` delivery was received (extracts the
    /// `msg_json` field), or `None` on timeout/disconnect.
    ///
    /// Timer deliveries are silently skipped (clients don't process timers).
    pub fn recv_timeout(&self, timeout: Duration) -> Option<String> {
        let deadline = std::time::Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(std::time::Instant::now());
            if remaining.is_zero() {
                return None;
            }
            match self.result_rx.recv_timeout(remaining) {
                Ok(Delivery::Message { msg_json, .. }) => return Some(msg_json),
                Ok(Delivery::Timer { .. }) => {
                    // Skip timers, keep waiting
                    continue;
                }
                Err(_) => return None,
            }
        }
    }

    /// Non-blocking attempt to receive a message.
    ///
    /// Returns `Some(json)` if a `Message` delivery is immediately available,
    /// `None` otherwise.
    pub fn try_recv(&self) -> Option<String> {
        loop {
            match self.result_rx.try_recv() {
                Ok(Delivery::Message { msg_json, .. }) => return Some(msg_json),
                Ok(Delivery::Timer { .. }) => continue,
                Err(_) => return None,
            }
        }
    }
}

impl Drop for ClientBridge {
    fn drop(&mut self) {
        // Deregister from the network so the sender is cleaned up.
        self.network.deregister(&self.my_addr);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_bridge_send_and_recv() {
        let net = Network::new();
        let bridge = ClientBridge::new(net.clone(), Address::new("client1"));

        // Register a "server" inbox so we can verify the bridge's send
        let server_addr = Address::new("server");
        let server_rx = net.register(server_addr.clone());

        // Bridge sends to server
        bridge.send(server_addr.clone(), r#"{"Get":"key1"}"#.to_string());

        let delivery = server_rx.recv_timeout(Duration::from_secs(1)).unwrap();
        match delivery {
            Delivery::Message { from, to, msg_json } => {
                assert_eq!(from, Address::new("client1"));
                assert_eq!(to, server_addr);
                assert_eq!(msg_json, r#"{"Get":"key1"}"#);
            }
            _ => panic!("Expected Message delivery"),
        }
    }

    #[test]
    fn client_bridge_recv_message() {
        let net = Network::new();
        let bridge = ClientBridge::new(net.clone(), Address::new("client1"));

        // Someone sends a message to the bridge's address
        net.send(
            Address::new("server"),
            Address::new("client1"),
            r#"{"Ok":"value1"}"#.to_string(),
        );

        let result = bridge.recv_timeout(Duration::from_secs(1));
        assert_eq!(result, Some(r#"{"Ok":"value1"}"#.to_string()));
    }

    #[test]
    fn client_bridge_recv_timeout_returns_none() {
        let net = Network::new();
        let bridge = ClientBridge::new(net.clone(), Address::new("client1"));

        // Nobody sends anything — should timeout
        let result = bridge.recv_timeout(Duration::from_millis(50));
        assert_eq!(result, None);
    }

    #[test]
    fn client_bridge_drop_deregisters() {
        let net = Network::new();
        {
            let _bridge = ClientBridge::new(net.clone(), Address::new("client1"));
            // bridge is registered
        }
        // After drop, we should be able to register the same address again
        let _rx = net.register(Address::new("client1"));
    }
}
