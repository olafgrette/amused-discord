//! Automatic typing indicators. Discord clears the last pulse on its own.

use super::{Discord, Route};
use amused_sdk::Client;
use tokio::time::{Instant, timeout_at};

impl Discord {
    /// Side-chat activity has a channel binding even when there is no Discord
    /// message to reply to. A missed pulse can wait for the next refresh.
    pub(crate) async fn activity_typing(&self, route: &Route, client: &Client, deadline: Instant) {
        let pulse = async {
            if !self.typing_allowed(route) || !catalog_ready(client).await {
                return;
            }
            if self.require_channel_write(route, deadline).await.is_ok()
                && catalog_ready(client).await
            {
                let _ = self.post_typing(route, deadline).await;
            }
        };
        let _ = timeout_at(deadline, pulse).await;
    }
}

async fn catalog_ready(client: &Client) -> bool {
    client
        .status_get()
        .await
        .is_ok_and(|s| crate::provider::catalog_ready(&s))
}
