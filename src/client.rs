pub mod body;
pub mod req;
pub mod resp;

mod param;
mod query;

use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use arc_swap::ArcSwap;
use derive_deftly::Deftly;
use pyo3::{
    IntoPyObjectExt, exceptions::PyValueError, prelude::*, pybacked::PyBackedStr, types::PyDict,
};
use req::{Request, WebSocketRequest};
use tokio_util::sync::CancellationToken;
use wreq::tls::trust::CertStore;

use self::{
    req::{execute_preconnect, execute_request, execute_websocket_request},
    resp::{BlockingResponse, BlockingWebSocket, Response, WebSocket},
};
use crate::{
    cookie::Jar,
    coroutine::{self, Coroutine},
    dns::{DnsOptions, HickoryResolver},
    emulate::EmulationLike,
    error::Error,
    extractor::{Extractor, Text},
    header::{HeaderMap, HeaderUpdate, OrigHeaderMap},
    http::Method,
    http1::Http1Options,
    http2::Http2Options,
    macros::reject_unknown_kwargs,
    proxy::{Proxies, Proxy},
    redirect, runtime,
    tls::{Identity, KeyLog, TlsOptions, TlsVerify, TlsVersion},
};

/// An IP socket address.
#[derive(Clone, Copy, PartialEq, Eq)]
#[pyclass(eq, str, frozen)]
pub struct SocketAddr(pub std::net::SocketAddr);

#[pymethods]
impl SocketAddr {
    /// Returns the IP address of the socket address.
    fn ip<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        self.0.ip().into_bound_py_any(py)
    }

    /// Returns the port number of the socket address.
    fn port(&self) -> u16 {
        self.0.port()
    }
}

impl_print_str!(Display, SocketAddr);

/// A builder for `Client`.
#[derive(Default, Clone, Deftly)]
#[derive_deftly(ExtractOptions)]
#[deftly(deny_unknown)]
struct Builder {
    runtime: Option<runtime::Runtime>,

    /// The Emulation settings for the client.
    emulation: Option<EmulationLike>,

    /// The user agent to use for the client.
    user_agent: Option<String>,

    /// The headers to use for the client.
    headers: Option<HeaderMap>,

    /// The original headers to use for the client.
    orig_headers: Option<OrigHeaderMap>,

    /// Whether to use referer.
    referer: Option<bool>,

    /// Whether to redirect policy.
    redirect: Option<redirect::Policy>,

    /// Whether to raise for status.
    raise_for_status: Option<bool>,

    // ========= Cookie options =========
    /// Whether to use cookie store.
    cookie_store: Option<bool>,

    /// Whether to use cookie store provider.
    cookie_provider: Option<Jar>,

    // ========= Timeout options =========
    /// The timeout to use for the client.
    timeout: Option<Duration>,

    /// The connect timeout to use for the client.
    connect_timeout: Option<Duration>,

    /// The read timeout to use for the client.
    read_timeout: Option<Duration>,

    // ========= TCP options =========
    /// Set that all sockets have `SO_KEEPALIVE` set with the supplied duration.
    tcp_keepalive: Option<Duration>,

    /// Set the interval between TCP keepalive probes.
    tcp_keepalive_interval: Option<Duration>,

    /// Set the number of retries for TCP keepalive.
    tcp_keepalive_retries: Option<u32>,

    /// Set an optional user timeout for TCP sockets.
    tcp_user_timeout: Option<Duration>,

    /// Set that all sockets have `NO_DELAY` set.
    tcp_nodelay: Option<bool>,

    /// Set that all sockets have `SO_REUSEADDR` set.
    tcp_reuse_address: Option<bool>,

    // ========= Connection pool options =========
    /// Set an optional timeout for idle sockets being kept-alive.
    pool_idle_timeout: Option<Duration>,

    /// Sets the maximum idle connection per host allowed in the pool.
    pool_max_idle_per_host: Option<usize>,

    /// Sets the maximum number of connections in the pool.
    pool_max_size: Option<usize>,

    // ========= Network options =========
    /// Whether to disable the proxy for the client.
    no_proxy: Option<bool>,

    /// The proxies to use for the client.
    proxies: Option<Proxies>,

    /// Bind to a local IP Address.
    local_address: Option<IpAddr>,

    /// Bind to local IP Addresses (IPv4, IPv6).
    local_addresses: Option<Extractor<(Option<Ipv4Addr>, Option<Ipv6Addr>)>>,

    /// Bind to an interface by `SO_BINDTODEVICE`.
    interface: Option<String>,

    /// Whether to use HTTPS only.
    https_only: Option<bool>,

    // ========= Protocol options =========
    /// Whether to use the HTTP/1 protocol only.
    http1_only: Option<bool>,

    /// Whether to use the HTTP/2 protocol only.
    http2_only: Option<bool>,

    /// Sets the HTTP/1 options for the client.
    http1_options: Option<Http1Options>,

    /// sets the HTTP/2 options for the client.
    http2_options: Option<Http2Options>,

    // ========= TLS options =========
    /// Whether to verify the SSL certificate or root certificate file path.
    tls_verify: Option<TlsVerify>,

    /// Whether to verify the hostname in the SSL certificate.
    tls_verify_hostname: Option<bool>,

    /// Represents a private key and X509 cert as a client certificate.
    tls_identity: Option<Identity>,

    /// Key logging policy for TLS session keys.
    tls_keylog: Option<KeyLog>,

    /// Add TLS information as `TlsInfo` extension to responses.
    tls_info: Option<bool>,

    /// The minimum TLS version to use for the client.
    tls_min_version: Option<TlsVersion>,

    /// The maximum TLS version to use for the client.
    tls_max_version: Option<TlsVersion>,

    /// Sets the TLS options for the client.
    tls_options: Option<TlsOptions>,

    // ========= DNS options =========
    dns_options: Option<DnsOptions>,

    // ========= Compression options =========
    /// Sets gzip as an accepted encoding.
    gzip: Option<bool>,

    /// Sets brotli as an accepted encoding.
    brotli: Option<bool>,

    /// Sets deflate as an accepted encoding.
    deflate: Option<bool>,

    /// Sets zstd as an accepted encoding.
    zstd: Option<bool>,
}

/// The swappable state of a `Client`.
///
/// The headers and the proxies are stored next to the `wreq::Client` they were built
/// into, so that all of them are replaced at once whenever the client is updated.
#[derive(Default)]
struct Inner {
    client: wreq::Client,
    headers: Option<HeaderMap>,
    proxies: Option<Vec<Proxy>>,
}

/// A client for making HTTP requests.
/// Unknown keyword arguments raise `TypeError` at call time.
#[derive(Clone)]
#[pyclass(subclass, frozen)]
pub struct Client {
    inner: Arc<ArcSwap<Inner>>,
    /// The configuration the client was built from, kept to rebuild it when its headers
    /// or proxies are replaced.
    config: Option<Arc<Builder>>,
    /// Serializes the rebuilds of the client, so that concurrent updates of its headers
    /// and proxies cannot lose each other.
    rebuild: Arc<Mutex<()>>,
    /// Runs this client's requests and response reads, keeping the runtime alive.
    runtime: runtime::Runtime,
    /// Cancelled by `close()`; pending and new requests then fail with `CancelledError`.
    cancel: CancellationToken,
    /// Turn error statuses into exceptions for every request.
    raise_for_status: bool,

    /// Get the cookie jar of the client.
    #[pyo3(get)]
    cookie_jar: Option<Jar>,
}

/// The default headers of a `Client`.
///
/// This is a snapshot of the headers of the client it was taken from: mutating it
/// rebuilds that client, so that the change applies to the requests made afterwards.
#[pyclass(extends = HeaderMap)]
pub struct ClientHeaders(Client);

/// A blocking client for making HTTP requests.
/// Unknown keyword arguments raise `TypeError` when the function is called.
#[derive(Default)]
#[pyclass(name = "Client", subclass, frozen)]
pub struct BlockingClient(Client);

// ===== impl Client =====

impl Client {
    /// Locks the client for a rebuild.
    #[inline]
    fn lock(&self) -> MutexGuard<'_, ()> {
        self.rebuild.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Rebuilds the client with the given headers and proxies, keeping the rest of its
    /// configuration. The client is left untouched when the rebuild fails.
    fn store(&self, headers: Option<HeaderMap>, proxies: Option<Vec<Proxy>>) -> PyResult<()> {
        let client = build_client(
            self.config.as_deref().cloned(),
            headers.clone(),
            proxies.clone(),
        )?;

        self.inner.store(Arc::new(Inner {
            client,
            headers,
            proxies,
        }));
        Ok(())
    }

    /// Return a coroutine named `qualname` that sends the request when awaited.
    fn send<'py>(
        &self,
        py: Python<'py>,
        qualname: &'static str,
        method: Method,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        let kwds = reject_unknown_kwargs(kwds, Request::FIELDS)?.map(Bound::unbind);
        coroutine::managed(py, qualname, self.clone().execute(method, url, kwds))
    }

    /// Send a request on the client's runtime, extracting options on first await so an
    /// async generator body binds to the running loop.
    pub(crate) async fn execute(
        self,
        method: Method,
        url: PyBackedStr,
        kwds: Option<Py<PyDict>>,
    ) -> PyResult<Response> {
        let kwds = Python::attach(|py| kwds.map(|kwds| kwds.bind(py).extract()).transpose())?;
        self.runtime
            .clone()
            .run_task(execute_request(self, method, url, kwds))
            .await
    }

    /// Open a WebSocket on the client's runtime, extracting options on first await.
    pub(crate) async fn connect(
        self,
        url: PyBackedStr,
        kwds: Option<Py<PyDict>>,
    ) -> PyResult<WebSocket> {
        let kwds = Python::attach(|py| kwds.map(|kwds| kwds.bind(py).extract()).transpose())?;
        self.runtime
            .clone()
            .run_task(execute_websocket_request(self, url, kwds))
            .await
    }
}

impl Default for Client {
    fn default() -> Self {
        let runtime = runtime::Runtime::shared();
        Self {
            inner: Arc::default(),
            config: None,
            rebuild: Arc::default(),
            runtime: runtime.clone(),
            cancel: CancellationToken::new(),
            raise_for_status: false,
            cookie_jar: None,
        }
    }
}

impl Client {
    /// Build a client for either API from its options.
    fn build(py: Python, kwds: Option<Builder>) -> PyResult<Client> {
        let mut config = kwds;
        let mut runtime = None;
        let mut cookie_jar: Option<Jar> = None;
        let mut headers: Option<HeaderMap> = None;
        let mut proxies: Option<Vec<Proxy>> = None;
        let mut raise_for_status = false;

        if let Some(config) = config.as_mut() {
            // Runtime options. The runtime is kept on the client, apart from the
            // configuration that its rebuilds go through.
            runtime = config.runtime.take();

            // Cookie options. The jar is resolved upfront, so that it survives the
            // rebuilds of the client triggered by a header or proxy update.
            cookie_jar = match config.cookie_provider.take() {
                Some(jar) => Some(jar),
                // `cookie_store` is true and no provider was given, so create a default jar to
                // be accessed later through the client interface.
                None => config.cookie_store.unwrap_or_default().then(Jar::new),
            };
            config.cookie_provider = cookie_jar.clone();

            // TLS options. The certificate is resolved upfront, so that the rebuilds of
            // the client cannot fail on, nor pick up a change of, a certificate file.
            config.tls_verify = config
                .tls_verify
                .take()
                .map(TlsVerify::resolve)
                .transpose()?;

            // Default headers and network options. Both are kept apart from the rest of
            // the configuration, since they can be replaced after the client is created.
            headers = config.headers.take();
            proxies = config.proxies.take().map(|proxies| proxies.0);

            raise_for_status = config.raise_for_status.unwrap_or(false);
        }

        py.detach(move || {
            let runtime = match runtime {
                Some(runtime) => runtime.select()?,
                None => runtime::Runtime::shared().clone(),
            };
            let client = build_client(config.clone(), headers.clone(), proxies.clone())?;
            Ok(Client {
                inner: Arc::new(ArcSwap::from_pointee(Inner {
                    client,
                    headers,
                    proxies,
                })),
                config: config.map(Arc::new),
                rebuild: Arc::default(),
                runtime,
                cancel: CancellationToken::new(),
                raise_for_status,
                cookie_jar,
            })
        })
    }
}

#[pymethods]
impl Client {
    /// Creates a new Client instance.
    #[new]
    #[pyo3(signature = (**kwds))]
    fn new(py: Python, kwds: Option<Builder>) -> PyResult<Client> {
        // Nothing would drive its work while a coroutine waits.
        if kwds
            .as_ref()
            .and_then(|config| config.runtime.as_ref())
            .is_some_and(runtime::Runtime::is_current_thread)
        {
            return Err(PyValueError::new_err(
                "CURRENT_THREAD runtimes only serve blocking clients",
            ));
        }
        Client::build(py, kwds)
    }

    /// Cancel pending requests and reject new ones with asyncio.CancelledError.
    /// Existing responses, WebSockets and the shared runtime remain usable.
    pub fn close(&self) {
        self.cancel.cancel();
    }

    /// The runtime used by this client and its responses.
    #[getter]
    pub fn runtime(&self) -> runtime::Runtime {
        self.runtime.clone()
    }

    /// Get the default headers of the client.
    #[getter]
    pub fn headers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, ClientHeaders>> {
        let headers = self.inner.load().headers.clone().unwrap_or_default();
        Bound::new(py, (ClientHeaders(self.clone()), headers))
    }

    /// Set the default headers of the client.
    ///
    /// The client is rebuilt with the given headers, keeping the rest of its
    /// configuration and its cookie jar, so the previously set headers are dropped while
    /// the ones coming from the emulation are kept. Requests made afterwards carry the
    /// new headers, while the ones already in flight keep using the previous ones.
    #[setter]
    pub fn set_headers(&self, py: Python, headers: Option<HeaderMap>) -> PyResult<()> {
        py.detach(|| {
            let _guard = self.lock();
            let proxies = self.inner.load().proxies.clone();
            self.store(headers, proxies)
        })
    }

    /// Get the proxies of the client.
    #[getter]
    pub fn proxies(&self) -> Option<Vec<Proxy>> {
        self.inner.load().proxies.clone()
    }

    /// Set the proxies of the client.
    ///
    /// The client is rebuilt with the given proxies, keeping the rest of its
    /// configuration and its cookie jar. Requests made afterwards go through the new
    /// proxies, while the ones already in flight keep using the previous ones. Setting
    /// `None` restores the default behaviour of using the system proxies.
    #[setter]
    pub fn set_proxies(&self, py: Python, proxies: Option<Proxies>) -> PyResult<()> {
        let proxies = proxies.map(|proxies| proxies.0);
        py.detach(|| {
            let _guard = self.lock();
            let headers = self.inner.load().headers.clone();
            self.store(headers, proxies)
        })
    }

    /// Make a GET request to the given URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn get<'py>(
        &self,
        py: Python<'py>,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        self.send(py, "Client.get", Method::GET, url, kwds)
    }

    /// Make a HEAD request to the given URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn head<'py>(
        &self,
        py: Python<'py>,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        self.send(py, "Client.head", Method::HEAD, url, kwds)
    }

    /// Make a POST request to the given URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn post<'py>(
        &self,
        py: Python<'py>,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        self.send(py, "Client.post", Method::POST, url, kwds)
    }

    /// Make a PUT request to the given URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn put<'py>(
        &self,
        py: Python<'py>,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        self.send(py, "Client.put", Method::PUT, url, kwds)
    }

    /// Make a DELETE request to the given URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn delete<'py>(
        &self,
        py: Python<'py>,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        self.send(py, "Client.delete", Method::DELETE, url, kwds)
    }

    /// Make a PATCH request to the given URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn patch<'py>(
        &self,
        py: Python<'py>,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        self.send(py, "Client.patch", Method::PATCH, url, kwds)
    }

    /// Make a OPTIONS request to the given URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn options<'py>(
        &self,
        py: Python<'py>,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        self.send(py, "Client.options", Method::OPTIONS, url, kwds)
    }

    /// Make a TRACE request to the given URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn trace<'py>(
        &self,
        py: Python<'py>,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        self.send(py, "Client.trace", Method::TRACE, url, kwds)
    }

    /// Make a request with the given method and URL.
    /// Unknown keywords raise `TypeError` when this method is called.
    #[pyo3(signature = (method, url, **kwds))]
    pub fn request<'py>(
        &self,
        py: Python<'py>,
        method: Method,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        self.send(py, "Client.request", method, url, kwds)
    }

    /// Open a connection to the origin of `url`, and leave it idle in the pool.
    ///
    /// The connection is made the way a request to `url` would make it: through
    /// the same proxies, with the same TLS and HTTP/2 settings. Each call opens
    /// a new connection, whether or not one is already idle, so it is worth it
    /// only where the request that will use it cannot be made yet.
    #[pyo3(signature = (url))]
    pub fn preconnect<'py>(
        &self,
        py: Python<'py>,
        url: PyBackedStr,
    ) -> PyResult<Bound<'py, Coroutine>> {
        coroutine::spawn(
            py,
            "Client.preconnect",
            &self.runtime,
            execute_preconnect(self.clone(), url),
        )
    }

    /// Make a WebSocket request to the given URL.
    /// Unknown keywords raise `TypeError` when this method is called.
    #[pyo3(signature = (url, **kwds))]
    pub fn websocket<'py>(
        &self,
        py: Python<'py>,
        url: PyBackedStr,
        kwds: Option<Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        let kwds = reject_unknown_kwargs(kwds, WebSocketRequest::FIELDS)?.map(Bound::unbind);
        coroutine::managed(py, "Client.websocket", self.clone().connect(url, kwds))
    }
}

#[pymethods]
impl Client {
    fn __aenter__(slf: Bound<'_, Self>) -> PyResult<Bound<'_, Coroutine>> {
        coroutine::ready("Client.__aenter__", slf)
    }

    /// Close the client like `close()`: cancel pending requests and reject new ones.
    fn __aexit__<'py>(
        &self,
        py: Python<'py>,
        _exc_type: Py<PyAny>,
        _exc_val: Py<PyAny>,
        _traceback: Py<PyAny>,
    ) -> PyResult<Bound<'py, Coroutine>> {
        let cancel = self.cancel.clone();
        coroutine::local(py, "Client.__aexit__", async move {
            cancel.cancel();
            Ok(())
        })
    }
}

// ===== impl BlockingClient =====

#[pymethods]
impl BlockingClient {
    /// The runtime used by this client and its responses.
    #[getter]
    pub fn runtime(&self) -> runtime::Runtime {
        self.0.runtime()
    }

    /// Creates a new blocking Client instance.
    #[new]
    #[pyo3(signature = (**kwds))]
    fn new(py: Python, kwds: Option<Builder>) -> PyResult<BlockingClient> {
        Client::build(py, kwds).map(BlockingClient)
    }

    /// Get the cookie jar of the client.
    #[getter]
    pub fn cookie_jar(&self) -> Option<Jar> {
        self.0.cookie_jar.clone()
    }

    /// Get the default headers of the client.
    #[inline]
    #[getter]
    pub fn headers<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, ClientHeaders>> {
        self.0.headers(py)
    }

    /// Set the default headers of the client.
    ///
    /// The client is rebuilt with the given headers, keeping the rest of its
    /// configuration and its cookie jar, so the previously set headers are dropped while
    /// the ones coming from the emulation are kept. Requests made afterwards carry the
    /// new headers, while the ones already in flight keep using the previous ones.
    #[inline]
    #[setter]
    pub fn set_headers(&self, py: Python, headers: Option<HeaderMap>) -> PyResult<()> {
        self.0.set_headers(py, headers)
    }

    /// Get the proxies of the client.
    #[inline]
    #[getter]
    pub fn proxies(&self) -> Option<Vec<Proxy>> {
        self.0.proxies()
    }

    /// Set the proxies of the client.
    ///
    /// The client is rebuilt with the given proxies, keeping the rest of its
    /// configuration and its cookie jar. Requests made afterwards go through the new
    /// proxies, while the ones already in flight keep using the previous ones. Setting
    /// `None` restores the default behaviour of using the system proxies.
    #[inline]
    #[setter]
    pub fn set_proxies(&self, py: Python, proxies: Option<Proxies>) -> PyResult<()> {
        self.0.set_proxies(py, proxies)
    }

    /// Cancel pending requests and reject new ones with asyncio.CancelledError.
    /// Existing responses, WebSockets and the shared runtime remain usable.
    pub fn close(&self) {
        self.0.close();
    }

    /// Make a GET request to the specified URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn get(
        &self,
        py: Python<'_>,
        url: PyBackedStr,
        kwds: Option<Request>,
    ) -> PyResult<BlockingResponse> {
        self.request(py, Method::GET, url, kwds)
    }

    /// Make a POST request to the specified URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn post(
        &self,
        py: Python<'_>,
        url: PyBackedStr,
        kwds: Option<Request>,
    ) -> PyResult<BlockingResponse> {
        self.request(py, Method::POST, url, kwds)
    }

    /// Make a PUT request to the specified URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn put(
        &self,
        py: Python<'_>,
        url: PyBackedStr,
        kwds: Option<Request>,
    ) -> PyResult<BlockingResponse> {
        self.request(py, Method::PUT, url, kwds)
    }

    /// Make a PATCH request to the specified URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn patch(
        &self,
        py: Python<'_>,
        url: PyBackedStr,
        kwds: Option<Request>,
    ) -> PyResult<BlockingResponse> {
        self.request(py, Method::PATCH, url, kwds)
    }

    /// Make a DELETE request to the specified URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn delete(
        &self,
        py: Python<'_>,
        url: PyBackedStr,
        kwds: Option<Request>,
    ) -> PyResult<BlockingResponse> {
        self.request(py, Method::DELETE, url, kwds)
    }

    /// Make a HEAD request to the specified URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn head(
        &self,
        py: Python<'_>,
        url: PyBackedStr,
        kwds: Option<Request>,
    ) -> PyResult<BlockingResponse> {
        self.request(py, Method::HEAD, url, kwds)
    }

    /// Make a OPTIONS request to the specified URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn options(
        &self,
        py: Python<'_>,
        url: PyBackedStr,
        kwds: Option<Request>,
    ) -> PyResult<BlockingResponse> {
        self.request(py, Method::OPTIONS, url, kwds)
    }

    /// Make a TRACE request to the specified URL.
    #[pyo3(signature = (url, **kwds))]
    pub fn trace(
        &self,
        py: Python<'_>,
        url: PyBackedStr,
        kwds: Option<Request>,
    ) -> PyResult<BlockingResponse> {
        self.request(py, Method::TRACE, url, kwds)
    }

    /// Make a request with the specified method and URL.
    /// Unknown keywords raise `TypeError` when this method is called.
    #[pyo3(signature = (method, url, **kwds))]
    pub fn request(
        &self,
        py: Python,
        method: Method,
        url: PyBackedStr,
        kwds: Option<Request>,
    ) -> PyResult<BlockingResponse> {
        self.0
            .runtime
            .block_on_task(py, execute_request(self.0.clone(), method, url, kwds))
            .map(Into::into)
    }

    /// Open a connection to the origin of `url`, and leave it idle in the pool.
    ///
    /// The connection is made the way a request to `url` would make it: through
    /// the same proxies, with the same TLS and HTTP/2 settings. Each call opens
    /// a new connection, whether or not one is already idle, so it is worth it
    /// only where the request that will use it cannot be made yet.
    #[pyo3(signature = (url))]
    pub fn preconnect(&self, py: Python, url: PyBackedStr) -> PyResult<()> {
        self.0
            .runtime
            .block_on_task(py, execute_preconnect(self.0.clone(), url))
    }

    /// Make a WebSocket request to the specified URL.
    /// Unknown keywords raise `TypeError` when this method is called.
    #[pyo3(signature = (url, **kwds))]
    pub fn websocket(
        &self,
        py: Python,
        url: PyBackedStr,
        kwds: Option<WebSocketRequest>,
    ) -> PyResult<BlockingWebSocket> {
        self.0
            .runtime
            .block_on_task(py, execute_websocket_request(self.0.clone(), url, kwds))
            .map(Into::into)
    }
}

#[pymethods]
impl BlockingClient {
    fn __enter__(slf: PyRef<Self>) -> PyRef<Self> {
        slf
    }

    /// Close the client like `close()`: cancel pending requests and reject new ones.
    fn __exit__<'py>(
        &self,
        _py: Python<'py>,
        _exc_type: &Bound<'py, PyAny>,
        _exc_value: &Bound<'py, PyAny>,
        _traceback: &Bound<'py, PyAny>,
    ) {
        self.close();
    }
}

// ===== impl ClientHeaders =====

impl ClientHeaders {
    /// Applies an update to the headers of the client the view was taken from, and
    /// refreshes the view with the result.
    ///
    /// The headers are read back under the rebuild lock of the client, rather than taken
    /// from the view, so that concurrent updates cannot lose each other.
    fn apply(mut slf: PyRefMut<'_, Self>, py: Python, update: HeaderUpdate) -> PyResult<()> {
        let client = slf.0.clone();
        let headers = py.detach(move || {
            let _guard = client.lock();
            let inner = client.inner.load();

            let mut headers = inner.headers.clone().unwrap_or_default();
            update.apply(&mut headers);
            client.store(Some(headers.clone()), inner.proxies.clone())?;
            PyResult::Ok(headers)
        })?;

        slf.as_super().0 = headers.0;
        Ok(())
    }
}

#[pymethods]
impl ClientHeaders {
    /// Extend the headers of the client with the given headers.
    ///
    /// The value of a key that is already present is replaced, and a key that is missing
    /// is added.
    #[pyo3(signature = (headers))]
    fn update(slf: PyRefMut<'_, Self>, py: Python, headers: HeaderMap) -> PyResult<()> {
        Self::apply(slf, py, HeaderUpdate::Extend(headers))
    }

    /// Insert a key-value pair into the headers of the client.
    #[pyo3(signature = (key, value))]
    fn insert(slf: PyRefMut<'_, Self>, py: Python, key: PyBackedStr, value: Text) -> PyResult<()> {
        Self::apply(slf, py, HeaderUpdate::Insert(key, value))
    }

    /// Append a key-value pair to the headers of the client.
    #[pyo3(signature = (key, value))]
    fn append(slf: PyRefMut<'_, Self>, py: Python, key: PyBackedStr, value: Text) -> PyResult<()> {
        Self::apply(slf, py, HeaderUpdate::Append(key, value))
    }

    /// Remove a key-value pair from the headers of the client.
    #[pyo3(signature = (key))]
    fn remove(slf: PyRefMut<'_, Self>, py: Python, key: PyBackedStr) -> PyResult<()> {
        Self::apply(slf, py, HeaderUpdate::Remove(key))
    }

    /// Clears the headers of the client, removing all key-value pairs.
    fn clear(slf: PyRefMut<'_, Self>, py: Python) -> PyResult<()> {
        Self::apply(slf, py, HeaderUpdate::Clear)
    }
}

#[pymethods]
impl ClientHeaders {
    #[inline]
    fn __setitem__(
        slf: PyRefMut<'_, Self>,
        py: Python,
        key: PyBackedStr,
        value: Text,
    ) -> PyResult<()> {
        Self::insert(slf, py, key, value)
    }

    #[inline]
    fn __delitem__(slf: PyRefMut<'_, Self>, py: Python, key: PyBackedStr) -> PyResult<()> {
        Self::remove(slf, py, key)
    }
}

/// Builds the underlying client from the given configuration, headers and proxies.
fn build_client(
    config: Option<Builder>,
    mut headers: Option<HeaderMap>,
    mut proxies: Option<Vec<Proxy>>,
) -> PyResult<wreq::Client> {
    // Create the client builder.
    let mut builder = wreq::Client::builder();

    // Network options. The proxies are applied apart from the configuration, so that
    // they can be replaced on their own when the client is rebuilt.
    apply_option!(set_if_some_iter_inner, builder, proxies, proxy);

    if let Some(mut config) = config {
        // Emulation options.
        apply_option!(set_if_some, builder, config.emulation, emulation);

        // User agent options.
        apply_option!(
            set_if_some_map_ref,
            builder,
            config.user_agent,
            user_agent,
            String::as_str
        );

        // Original headers options.
        apply_option!(
            set_if_some_inner,
            builder,
            config.orig_headers,
            orig_headers
        );

        // Allow redirects options.
        apply_option!(set_if_some, builder, config.referer, referer);
        apply_option!(set_if_some_inner, builder, config.redirect, redirect);

        // Cookie options. The jar was resolved when the client was created.
        apply_option!(
            set_if_some_inner,
            builder,
            config.cookie_provider,
            cookie_provider
        );

        // TCP options.
        apply_option!(set_if_some, builder, config.tcp_keepalive, tcp_keepalive);
        apply_option!(
            set_if_some,
            builder,
            config.tcp_keepalive_interval,
            tcp_keepalive_interval
        );
        apply_option!(
            set_if_some,
            builder,
            config.tcp_keepalive_retries,
            tcp_keepalive_retries
        );
        #[cfg(any(target_os = "android", target_os = "fuchsia", target_os = "linux"))]
        apply_option!(
            set_if_some,
            builder,
            config.tcp_user_timeout,
            tcp_user_timeout
        );
        apply_option!(set_if_some, builder, config.tcp_nodelay, tcp_nodelay);
        apply_option!(
            set_if_some,
            builder,
            config.tcp_reuse_address,
            tcp_reuse_address
        );

        // Timeout options.
        apply_option!(set_if_some, builder, config.timeout, timeout);
        apply_option!(
            set_if_some,
            builder,
            config.connect_timeout,
            connect_timeout
        );
        apply_option!(set_if_some, builder, config.read_timeout, read_timeout);

        // Pool options.
        apply_option!(
            set_if_some,
            builder,
            config.pool_idle_timeout,
            pool_idle_timeout
        );
        apply_option!(
            set_if_some,
            builder,
            config.pool_max_idle_per_host,
            pool_max_idle_per_host
        );
        apply_option!(set_if_some, builder, config.pool_max_size, pool_max_size);

        // Protocol options.
        apply_option!(set_if_true, builder, config.http1_only, http1_only, false);
        apply_option!(set_if_true, builder, config.http2_only, http2_only, false);
        apply_option!(set_if_some, builder, config.https_only, https_only);
        apply_option!(
            set_if_some_inner,
            builder,
            config.http1_options,
            http1_options
        );
        apply_option!(
            set_if_some_inner,
            builder,
            config.http2_options,
            http2_options
        );

        // TLS options.
        apply_option!(
            set_if_some_map,
            builder,
            config.tls_min_version,
            tls_min_version,
            TlsVersion::into_ffi
        );
        apply_option!(
            set_if_some_map,
            builder,
            config.tls_max_version,
            tls_max_version,
            TlsVersion::into_ffi
        );
        apply_option!(set_if_some, builder, config.tls_info, tls_info);
        apply_option!(
            set_if_some,
            builder,
            config.tls_verify_hostname,
            tls_verify_hostname
        );
        apply_option!(
            set_if_some_inner,
            builder,
            config.tls_identity,
            tls_identity
        );
        apply_option!(set_if_some_inner, builder, config.tls_keylog, tls_keylog);
        apply_option!(set_if_some_inner, builder, config.tls_options, tls_options);
        if let Some(verify) = config.tls_verify.take() {
            builder = match verify {
                TlsVerify::Verification(verify) => builder.tls_cert_verification(verify),
                TlsVerify::CertificatePath(path_buf) => {
                    let pem_data = std::fs::read(path_buf)?;
                    let store = CertStore::from_pem_stack(pem_data).map_err(Error::Library)?;
                    builder.tls_cert_store(store)
                }
                TlsVerify::CertificateStore(cert_store) => builder.tls_cert_store(cert_store.0),
            }
        }

        // Network options.
        apply_option!(set_if_true, builder, config.no_proxy, no_proxy, false);
        apply_option!(set_if_some, builder, config.local_address, local_address);
        apply_option!(
            set_if_some_tuple_inner,
            builder,
            config.local_addresses,
            local_addresses
        );
        #[cfg(any(
            target_os = "android",
            target_os = "fuchsia",
            target_os = "linux",
            target_os = "ios",
            target_os = "visionos",
            target_os = "macos",
            target_os = "tvos",
            target_os = "watchos"
        ))]
        apply_option!(set_if_some, builder, config.interface, interface);

        // DNS options.
        if let Some(opts) = config.dns_options.take() {
            for (domain, addrs) in opts.resolve_to_addrs {
                builder = builder.resolve_to_addrs(domain.as_ref().to_string(), addrs);
            }

            if !opts.system_dns {
                builder = builder.dns_resolver(HickoryResolver::new(opts.lookup_ip_strategy)?);
            }
        }

        // Compression options.
        apply_option!(set_if_some, builder, config.gzip, gzip);
        apply_option!(set_if_some, builder, config.brotli, brotli);
        apply_option!(set_if_some, builder, config.deflate, deflate);
        apply_option!(set_if_some, builder, config.zstd, zstd);
    }

    // Default headers options. Applied apart from the configuration as well, but after
    // it, so that they keep taking precedence over the headers set by the emulation.
    apply_option!(set_if_some_inner, builder, headers, default_headers);

    builder.build().map_err(Error::Library).map_err(Into::into)
}
