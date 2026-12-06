//! Macros shared by the generated request builders.

/// Adds the per-call settings to a request builder that has an `options: CallOptions` field.
macro_rules! call_options {
    ($name:ident) => {
        impl $name {
            /// Sets the time allowed for each attempt of this call. The default is the
            /// client's timeout.
            pub fn timeout(mut self, timeout: std::time::Duration) -> Self {
                self.options.timeout = Some(timeout);
                self
            }

            /// Sets how many times this call is tried again when it fails. The default is the
            /// client's setting. 0 turns retries off.
            pub fn max_retries(mut self, max_retries: u32) -> Self {
                self.options.max_retries = Some(max_retries);
                self
            }

            /// Adds a request header to this call. It replaces an earlier header of the same
            /// name.
            pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
                self.options.headers.push((name.into(), value.into()));
                self
            }

            /// Adds a query parameter to this call, after the ones the request sends itself.
            /// Use it for a parameter this version of the crate does not know yet.
            pub fn query(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
                self.options.query.push((name.into(), value.into()));
                self
            }
        }
    };
}

/// Adds the stream settings to a stream request that has an `options: StreamOptions` field.
macro_rules! stream_options {
    ($name:ident) => {
        impl $name {
            /// Turns automatic reconnection on or off. It is on by default. When it is off, the
            /// stream ends on the first close.
            pub fn reconnect(mut self, reconnect: bool) -> Self {
                self.options.reconnect = reconnect;
                self
            }

            /// Sets the first wait between reconnection attempts. Each later wait doubles. The
            /// default is 500 ms.
            pub fn reconnect_initial_delay(mut self, delay: std::time::Duration) -> Self {
                if delay.is_zero() {
                    self.options.reject("the reconnect delay must be positive");
                }
                self.options.initial_delay = delay;
                self
            }

            /// Sets the longest wait between reconnection attempts. The default is 30 seconds.
            pub fn reconnect_max_delay(mut self, delay: std::time::Duration) -> Self {
                if delay.is_zero() {
                    self.options.reject("the reconnect delay must be positive");
                }
                self.options.max_delay = delay;
                self
            }

            /// Sets how many connection attempts in a row may fail before the stream gives up.
            /// By default it is 5 while the stream has never been open, and there is no limit
            /// once it has been.
            pub fn reconnect_max_attempts(mut self, attempts: u32) -> Self {
                if attempts == 0 {
                    self.options
                        .reject("the reconnect attempts must be at least 1");
                }
                self.options.max_attempts = Some(attempts);
                self
            }

            /// Sets how long a connection must stay open to count as healthy. After the loss of
            /// a healthy connection the waits start small again. The default is 5 seconds.
            pub fn reconnect_stable_after(mut self, time: std::time::Duration) -> Self {
                self.options.stable_after = time;
                self
            }

            /// Sets how long the stream waits for any message, a heartbeat included, before it
            /// drops the connection and reconnects. The server sends a heartbeat every 15
            /// seconds. The default is 45 seconds. A zero duration turns the check off.
            pub fn heartbeat_timeout(mut self, timeout: std::time::Duration) -> Self {
                self.options.heartbeat_timeout = (!timeout.is_zero()).then_some(timeout);
                self
            }

            /// Sets the time allowed for each connection attempt. The default is 15 seconds.
            pub fn connect_timeout(mut self, timeout: std::time::Duration) -> Self {
                if timeout.is_zero() {
                    self.options.reject("the connect timeout must be positive");
                }
                self.options.connect_timeout = timeout;
                self
            }

            /// Sets how many messages may wait to be read. When more arrive, the stream ends
            /// with [`Error::StreamBufferOverflow`](crate::Error::StreamBufferOverflow). The
            /// default is 65536.
            pub fn buffer(mut self, messages: usize) -> Self {
                if messages == 0 || messages > crate::stream::MAX_BUFFER {
                    self.options
                        .reject("the stream buffer must be from 1 to 16777216 messages");
                }
                self.options.buffer = messages;
                self
            }

            /// Delivers heartbeat messages too. They are hidden by default.
            pub fn heartbeats(mut self, deliver: bool) -> Self {
                self.options.heartbeats = deliver;
                self
            }

            /// Sets the time between usage messages, from 15 seconds to an hour, in whole
            /// seconds. A zero duration turns them off. The multiplexed stream sends one every
            /// 60 seconds unless told otherwise. The other streams send none unless asked.
            pub fn usage_interval(mut self, interval: std::time::Duration) -> Self {
                if interval.subsec_nanos() != 0 {
                    self.options
                        .reject("the usage interval must be a whole number of seconds, or zero for off");
                }
                self.options.usage_interval = Some(interval);
                self
            }

            /// Sets a function to call each time a connection opens. Its argument is false for
            /// the first connection and true for a reconnection. The function runs on the
            /// stream's own task, so it must not block.
            pub fn on_open(mut self, callback: impl Fn(bool) + Send + Sync + 'static) -> Self {
                self.options.on_open = Some(std::sync::Arc::new(callback));
                self
            }

            /// Sets a function to call each time a connection ends, whether or not the stream
            /// reconnects. The function runs on the stream's own task, so it must not block.
            pub fn on_close(
                mut self,
                callback: impl Fn(crate::stream::StreamCloseInfo) + Send + Sync + 'static,
            ) -> Self {
                self.options.on_close = Some(std::sync::Arc::new(callback));
                self
            }
        }
    };
}
