# Proxies

Set `Client(proxies=[...])` to route a client's requests through a proxy, or
pass `proxy=...` to choose a proxy for one request. These options work with
both the asynchronous and [blocking API](blocking.md).

| Constructor | Requests it handles |
| --- | --- |
| `Proxy.all(url)` | HTTP and HTTPS destinations |
| `Proxy.http(url)` | HTTP destinations |
| `Proxy.https(url)` | HTTPS destinations |
| `Proxy.unix(path)` | A local service on a Unix socket |

`http` and `https` select the destination scheme. The proxy URL separately
specifies how to connect to the proxy: for example,
`Proxy.https("http://proxy.example.com:8080")` tunnels HTTPS requests through
an HTTP proxy.

## Configuring a client

Replace the example address with a running proxy before executing this example.

```python
import asyncio
from wreq import Client, Proxy


async def main():
    async with Client(
        proxies=[Proxy.all("http://proxy.example.com:8080")]
    ) as client:
        async with client.get("https://httpbin.org/ip") as response:
            print(await response.json())


asyncio.run(main())
```

By default, a client without `proxies` uses the system proxy: the
`HTTP_PROXY`, `HTTPS_PROXY`, `ALL_PROXY` and `NO_PROXY` environment variables
(and their lowercase forms), plus the operating system proxy settings on macOS
and Windows.

For direct connections that ignore environment and system proxy settings, use
`Client(no_proxy=True)`. This also clears proxies configured on that client.
To exclude hosts from a particular proxy, pass an exclusion list when creating
it:

```python
from wreq import Proxy

proxy = Proxy.all(
    "http://proxy.example.com:8080",
    exclusion="localhost,127.0.0.1,internal.example.com",
)
```

## Changing the proxy at runtime

The proxies of a client are not frozen at construction time: assigning to the
`proxies` attribute swaps them for every request made afterwards, which is handy
to rotate through a pool of proxies while reusing the same client.

```python
import asyncio
from wreq import Client, Proxy

POOL = [
    "http://proxy-1.example.com:8080",
    "http://proxy-2.example.com:8080",
    "http://proxy-3.example.com:8080",
]


async def main():
    async with Client(cookie_store=True) as client:
        for url in POOL:
            client.proxies = Proxy.all(url)
            async with client.get("https://httpbin.org/ip") as response:
                print(await response.json())

        # Go back to the system proxy settings.
        client.proxies = None


asyncio.run(main())
```

The rest of the client configuration — headers, emulation, timeouts, TLS
options — and its cookie jar are kept across the change. Requests already in
flight keep using the proxy they started with, and connections opened through
the previous proxies are not reused.

Both the attribute and the `proxies=` argument of the constructor take either a
single `Proxy` or a sequence of them, so the brackets can be dropped when there
is only one:

```python
client = Client(proxies=Proxy.all("http://proxy.example.com:8080"))
client.proxies = Proxy.all("http://other.example.com:8080")
```

Reading the attribute always gives back a list, or `None` when the client has
no proxies:

```python
client = Client(proxies=Proxy.all("http://proxy.example.com:8080"))
print(client.proxies)  # [<Proxy ...>]
```

A client created with `no_proxy=True` never uses a proxy, just like when both
options are passed to the constructor. The same attribute is available on the
[blocking client](blocking.md).

## Proxy authentication

Supply both `username` and `password`, or include them in the proxy URL.

```python
from wreq import Proxy

proxy = Proxy.all(
    "http://proxy.example.com:8080",
    username="username",
    password="password",
)
```

For a proxy that expects another HTTP authorization scheme, use
`custom_http_auth="Bearer example-token"`. These options authenticate to the
proxy; [request authentication](auth.md) authenticates to the destination.

## SOCKS proxies

Use `socks5://` for local DNS resolution or `socks5h://` to resolve destination
hostnames at the proxy. SOCKS4 and SOCKS4a URLs are also supported.

```python
from wreq import Proxy

proxy = Proxy.all("socks5h://username:password@127.0.0.1:1080")
```

Pass this object to `Client(proxies=[proxy])` or a request's `proxy` argument.

## Selecting a proxy for one request

Use the singular `proxy` argument on requests. `custom_http_headers` configures
headers for the HTTP proxy connection, such as headers required by a provider
on a CONNECT request. Use the request's `headers` argument for destination
headers.

```python
import asyncio
from wreq import Client, Proxy


async def main():
    async with Client() as client:
        async with client.get(
            "https://httpbin.org/ip",
            proxy=Proxy.all(
                "http://proxy.example.com:8080",
                custom_http_headers={"X-Proxy-Region": "us"},
            ),
        ) as response:
            print(await response.json())


asyncio.run(main())
```

## Unix sockets

On Unix platforms, `Proxy.unix` connects to a local socket. The example below
requires access to a running Docker daemon at `/var/run/docker.sock`. Change
the path and endpoint for another service. This constructor is not supported
on Windows.

```python
import asyncio
from wreq import Client, Proxy


async def main():
    async with Client() as client:
        async with client.get(
            "http://localhost/containers/json",
            proxy=Proxy.unix("/var/run/docker.sock"),
        ) as response:
            print(await response.json())


asyncio.run(main())
```

The URL supplies the HTTP request path and host; the connection uses the socket
instead of a TCP port.
