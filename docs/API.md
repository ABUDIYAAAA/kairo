---
title: Kairo Distributed Key-Value Cluster API v1.0.0
language_tabs:
  - shell: Shell
  - http: HTTP
  - javascript: JavaScript
  - ruby: Ruby
  - python: Python
  - php: PHP
  - java: Java
  - go: Go
toc_footers: []
includes: []
search: true
highlight_theme: darkula
headingLevel: 2

---

<!-- Generator: Widdershins v4.0.1 -->

<h1 id="kairo-distributed-key-value-cluster-api">Kairo Distributed Key-Value Cluster API v1.0.0</h1>

> Scroll down for code samples, example requests and responses. Select a language for code samples from the tabs above or the mobile navigation menu.

Production-grade HTTP and Server-Sent Events (SSE) API for the **Kairo** distributed,
linearizable key-value storage engine powered by the Raft consensus protocol.

### Key Capabilities
- **Strict Linearizability**: Raft §8 ReadIndex protocol guarantees linearizable reads across node failovers.
- **Ultra-low Latency Stale Reads**: Optional local in-memory reads bypass consensus for sub-millisecond reads.
- **Distributed Optimistic Concurrency Control (OCC)**: Server-enforced atomic `CompareAndSwap` (CAS).
- **Real-Time Streaming Watches**: Server-Sent Events (`text/event-stream`) with automatic resume and historical replay.
- **Dynamic Cluster Membership**: Online learner onboarding, voter promotion, and node eviction.

Base URLs:

* <a href="http://127.0.0.1:9001">http://127.0.0.1:9001</a>

* <a href="http://127.0.0.1:9002">http://127.0.0.1:9002</a>

* <a href="http://127.0.0.1:9003">http://127.0.0.1:9003</a>

* <a href="http://127.0.0.1:8999">http://127.0.0.1:8999</a>

Web: <a href="https://github.com/ABUDIYAAAA/kairo">Kairo Team</a> 
License: <a href="https://www.apache.org/licenses/LICENSE-2.0.html">Apache-2.0</a>

# Authentication

- HTTP Authentication, scheme: basic HTTP Basic Authentication enforced on all operational endpoints.
Credentials persist across reboots in `data/auth.json`. Default: `kairo:kairo-secret`.

<h1 id="kairo-distributed-key-value-cluster-api-default">Default</h1>

## Liveness probe

<a id="opIdgetHealthz"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/healthz \
  -H 'Accept: application/json'

```

```http
GET http://127.0.0.1:9001/healthz HTTP/1.1
Host: 127.0.0.1:9001
Accept: application/json

```

```javascript

const headers = {
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/healthz',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'application/json'
}

result = RestClient.get 'http://127.0.0.1:9001/healthz',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'application/json'
}

r = requests.get('http://127.0.0.1:9001/healthz', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/healthz', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/healthz");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/healthz", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /healthz`

Returns HTTP 200 if the node HTTP server process is running. Bypasses authentication.

> Example responses

> 200 Response

```json
{
  "status": "ok"
}
```

<h3 id="liveness-probe-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Node is alive|Inline|
|405|[Method Not Allowed](https://tools.ietf.org/html/rfc7231#section-6.5.5)|Method not allowed|[ErrorResponse](#schemaerrorresponse)|
|500|[Internal Server Error](https://tools.ietf.org/html/rfc7231#section-6.6.1)|Node process unresponsive|[ErrorResponse](#schemaerrorresponse)|

<h3 id="liveness-probe-responseschema">Response Schema</h3>

Status Code **200**

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|» status|string|false|none|none|

<aside class="success">
This operation does not require authentication
</aside>

## Kubernetes liveness probe

<a id="opIdgetLivez"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/livez \
  -H 'Accept: application/json'

```

```http
GET http://127.0.0.1:9001/livez HTTP/1.1
Host: 127.0.0.1:9001
Accept: application/json

```

```javascript

const headers = {
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/livez',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'application/json'
}

result = RestClient.get 'http://127.0.0.1:9001/livez',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'application/json'
}

r = requests.get('http://127.0.0.1:9001/livez', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/livez', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/livez");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/livez", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /livez`

Alias of `/healthz`. Bypasses authentication.

> Example responses

> 200 Response

```json
{
  "status": "ok"
}
```

<h3 id="kubernetes-liveness-probe-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Node is alive|Inline|
|405|[Method Not Allowed](https://tools.ietf.org/html/rfc7231#section-6.5.5)|Method not allowed|[ErrorResponse](#schemaerrorresponse)|
|500|[Internal Server Error](https://tools.ietf.org/html/rfc7231#section-6.6.1)|Node process unresponsive|[ErrorResponse](#schemaerrorresponse)|

<h3 id="kubernetes-liveness-probe-responseschema">Response Schema</h3>

Status Code **200**

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|» status|string|false|none|none|

<aside class="success">
This operation does not require authentication
</aside>

## Node and cluster status

<a id="opIdgetStatus"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/status \
  -H 'Accept: application/json'

```

```http
GET http://127.0.0.1:9001/status HTTP/1.1
Host: 127.0.0.1:9001
Accept: application/json

```

```javascript

const headers = {
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/status',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'application/json'
}

result = RestClient.get 'http://127.0.0.1:9001/status',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'application/json'
}

r = requests.get('http://127.0.0.1:9001/status', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/status', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/status");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/status", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /status`

Returns the current Raft role, term, leader ID, topology revision, and peer heartbeat health.

> Example responses

> 200 Response

```json
{
  "node_id": 1,
  "role": "Leader",
  "term": 4,
  "leader_id": 1,
  "conf_rev": 3,
  "peer_health": {
    "2": true,
    "3": true
  },
  "memory_used_bytes": 1048576,
  "memory_max_bytes": 536870912,
  "eviction_policy": "reject"
}
```

<h3 id="node-and-cluster-status-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Operational node status|[StatusResponse](#schemastatusresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|200|X-Kairo-Leader-Id|integer||Node ID of the currently acknowledged Raft leader.|
|200|X-Kairo-Term|integer||Current monotonic Raft election term.|
|200|X-Kairo-Conf-Rev|integer||Monotonic configuration revision counter for cluster topology.|
|200|X-Kairo-Active-Peers|string||Comma-separated list of active peer IDs currently reachable by the leader.|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Retrieve key-value pair

<a id="opIdgetKey"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/get?key=configs%2Fcluster-name \
  -H 'Accept: application/json'

```

```http
GET http://127.0.0.1:9001/get?key=configs%2Fcluster-name HTTP/1.1
Host: 127.0.0.1:9001
Accept: application/json

```

```javascript

const headers = {
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/get?key=configs%2Fcluster-name',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'application/json'
}

result = RestClient.get 'http://127.0.0.1:9001/get',
  params: {
  'key' => 'string'
}, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'application/json'
}

r = requests.get('http://127.0.0.1:9001/get', params={
  'key': 'configs/cluster-name'
}, headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/get', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/get?key=configs%2Fcluster-name");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/get", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /get`

Retrieves the value, per-key version, and cluster modification revision for a key.
- **Linearizable read (default)**: Quorum confirmed via Raft §8 ReadIndex.
- **Stale read (`stale=true` or `consistent=false`)**: Read directly from local in-memory state machine.

<h3 id="retrieve-key-value-pair-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|key|query|string|true|Target key to retrieve.|
|stale|query|boolean|false|When `true`, serves sub-millisecond read directly from local memory without Raft round-trip.|
|consistent|query|boolean|false|When `false`, acts as alias for `stale=true`.|

> Example responses

> 200 Response

```json
{
  "key": "configs/cluster-name",
  "value": "us-east-prod",
  "version": 1,
  "mod_revision": 42
}
```

<h3 id="retrieve-key-value-pair-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Key found and retrieved successfully|[Item](#schemaitem)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Missing key query parameter|[ErrorResponse](#schemaerrorresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Key does not exist|[ErrorResponse](#schemaerrorresponse)|
|503|[Service Unavailable](https://tools.ietf.org/html/rfc7231#section-6.6.4)|Cluster has no elected leader|[ErrorResponse](#schemaerrorresponse)|
|507|[Insufficient Storage](https://tools.ietf.org/html/rfc2518#section-10.6)|Memory limit exceeded (quota exhausted)|[ErrorResponse](#schemaerrorresponse)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|200|X-Kairo-Leader-Id|integer||Node ID of the currently acknowledged Raft leader.|
|200|X-Kairo-Term|integer||Current monotonic Raft election term.|
|200|X-Kairo-Conf-Rev|integer||Monotonic configuration revision counter for cluster topology.|
|200|X-Kairo-Active-Peers|string||Comma-separated list of active peer IDs currently reachable by the leader.|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Upsert key or atomic Compare-And-Swap (CAS)

<a id="opIdputKey"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/put \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/put HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "key": "configs/cluster-name",
  "value": "us-east-prod",
  "expected_version": 0
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/put',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/put',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/put', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/put', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/put");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/put", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /put`

Applies a write to the distributed state machine via Raft consensus.
If `expected_version` is supplied:
- `0`: Succeeds only if key does not exist (Create If Not Present).
- `> 0`: Succeeds only if current version equals `expected_version`.
Returns HTTP 409 Conflict if current version does not match.

> Body parameter

```json
{
  "key": "configs/cluster-name",
  "value": "us-east-prod",
  "expected_version": 0
}
```

<h3 id="upsert-key-or-atomic-compare-and-swap-(cas)-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|[PutRequest](#schemaputrequest)|true|none|

> Example responses

> 200 Response

```json
{
  "status": "ok",
  "key": "configs/cluster-name",
  "value": "us-east-prod",
  "version": 2,
  "mod_revision": 43
}
```

<h3 id="upsert-key-or-atomic-compare-and-swap-(cas)-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Mutation committed to Raft quorum|[PutResponse](#schemaputresponse)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Invalid JSON or empty key|[ErrorResponse](#schemaerrorresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|409|[Conflict](https://tools.ietf.org/html/rfc7231#section-6.5.8)|Version mismatch (CAS conflict)|[ErrorResponse](#schemaerrorresponse)|
|503|[Service Unavailable](https://tools.ietf.org/html/rfc7231#section-6.6.4)|Cluster has no elected leader|[ErrorResponse](#schemaerrorresponse)|
|507|[Insufficient Storage](https://tools.ietf.org/html/rfc2518#section-10.6)|Memory limit exceeded (quota exhausted)|[ErrorResponse](#schemaerrorresponse)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|200|X-Kairo-Leader-Id|integer||Node ID of the currently acknowledged Raft leader.|
|200|X-Kairo-Term|integer||Current monotonic Raft election term.|
|200|X-Kairo-Conf-Rev|integer||Monotonic configuration revision counter for cluster topology.|
|200|X-Kairo-Active-Peers|string||Comma-separated list of active peer IDs currently reachable by the leader.|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Delete key

<a id="opIddeleteKey"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/delete \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/delete HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "key": "configs/cluster-name"
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/delete',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/delete',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/delete', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/delete', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/delete");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/delete", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /delete`

Removes a key from the state machine via Raft consensus. Returns the deleted record metadata.

> Body parameter

```json
{
  "key": "configs/cluster-name"
}
```

<h3 id="delete-key-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|[DeleteRequest](#schemadeleterequest)|true|none|

> Example responses

> 200 Response

```json
{
  "status": "deleted",
  "key": "configs/cluster-name",
  "value": "us-east-prod",
  "version": 3,
  "mod_revision": 44
}
```

<h3 id="delete-key-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Key deleted successfully|[DeleteResponse](#schemadeleteresponse)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Invalid JSON or empty key|[ErrorResponse](#schemaerrorresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Key not found|[ErrorResponse](#schemaerrorresponse)|
|503|[Service Unavailable](https://tools.ietf.org/html/rfc7231#section-6.6.4)|Cluster has no elected leader|[ErrorResponse](#schemaerrorresponse)|
|507|[Insufficient Storage](https://tools.ietf.org/html/rfc2518#section-10.6)|Memory limit exceeded (quota exhausted)|[ErrorResponse](#schemaerrorresponse)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|200|X-Kairo-Leader-Id|integer||Node ID of the currently acknowledged Raft leader.|
|200|X-Kairo-Term|integer||Current monotonic Raft election term.|
|200|X-Kairo-Conf-Rev|integer||Monotonic configuration revision counter for cluster topology.|
|200|X-Kairo-Active-Peers|string||Comma-separated list of active peer IDs currently reachable by the leader.|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Real-time key modification watch stream (SSE)

<a id="opIdwatchKeys"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/watch?key=configs%2F \
  -H 'Accept: text/event-stream'

```

```http
GET http://127.0.0.1:9001/watch?key=configs%2F HTTP/1.1
Host: 127.0.0.1:9001
Accept: text/event-stream

```

```javascript

const headers = {
  'Accept':'text/event-stream'
};

fetch('http://127.0.0.1:9001/watch?key=configs%2F',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'text/event-stream'
}

result = RestClient.get 'http://127.0.0.1:9001/watch',
  params: {
  'key' => 'string'
}, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'text/event-stream'
}

r = requests.get('http://127.0.0.1:9001/watch', params={
  'key': 'configs/'
}, headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'text/event-stream',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/watch', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/watch?key=configs%2F");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"text/event-stream"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/watch", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /watch`

Subscribes to mutation events (PUT, DELETE) for a key or prefix via Server-Sent Events (SSE).
- **Historical Replay**: Specify `since_rev` to replay missed events from past Raft commits.
- **Single Event Mode**: Set `stream=false` to return the first matching event as regular JSON.
- **Prefix Watching**: Set `prefix=true` to match all keys beginning with the query string.

<h3 id="real-time-key-modification-watch-stream-(sse)-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|key|query|string|true|none|
|prefix|query|boolean|false|none|
|since_rev|query|integer|false|Replay mutations occurring strictly after this global revision.|
|stream|query|boolean|false|If `false`, delivers a single JSON event and terminates connection.|

> Example responses

> 200 Response

> 400 Response

```json
{
  "error": "key not found"
}
```

<h3 id="real-time-key-modification-watch-stream-(sse)-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Continuous Server-Sent Events (SSE) stream|[WatchEvent](#schemawatchevent)|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Missing key parameter|[ErrorResponse](#schemaerrorresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|410|[Gone](https://tools.ietf.org/html/rfc7231#section-6.5.9)|Requested revision has been compacted and pruned from memory|[ErrorResponse](#schemaerrorresponse)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Cluster topology and membership event stream (SSE)

<a id="opIdclusterEvents"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/cluster/events \
  -H 'Accept: text/event-stream'

```

```http
GET http://127.0.0.1:9001/cluster/events HTTP/1.1
Host: 127.0.0.1:9001
Accept: text/event-stream

```

```javascript

const headers = {
  'Accept':'text/event-stream'
};

fetch('http://127.0.0.1:9001/cluster/events',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'text/event-stream'
}

result = RestClient.get 'http://127.0.0.1:9001/cluster/events',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'text/event-stream'
}

r = requests.get('http://127.0.0.1:9001/cluster/events', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'text/event-stream',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/cluster/events', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/cluster/events");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"text/event-stream"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/cluster/events", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /cluster/events`

Real-time SSE stream of cluster state changes (leader elections, node heartbeats, membership updates).
Immediately yields an initial `init` event containing the current cluster snapshot upon connection.

> Example responses

> 200 Response

> 401 Response

```json
{
  "error": "key not found"
}
```

<h3 id="cluster-topology-and-membership-event-stream-(sse)-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Continuous Server-Sent Events stream|[ClusterEvent](#schemaclusterevent)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Trigger manual snapshot and log compaction

<a id="opIdcreateSnapshot"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/snapshot \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/snapshot HTTP/1.1
Host: 127.0.0.1:9001
Accept: application/json

```

```javascript

const headers = {
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/snapshot',
{
  method: 'POST',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/snapshot',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/snapshot', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/snapshot', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/snapshot");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/snapshot", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /snapshot`

Persists the state machine to disk and compacts preceding Raft log entries.

> Example responses

> 200 Response

```json
{
  "status": "ok"
}
```

<h3 id="trigger-manual-snapshot-and-log-compaction-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Snapshot completed successfully|Inline|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|500|[Internal Server Error](https://tools.ietf.org/html/rfc7231#section-6.6.1)|Snapshot execution failed|[ErrorResponse](#schemaerrorresponse)|

<h3 id="trigger-manual-snapshot-and-log-compaction-responseschema">Response Schema</h3>

Status Code **200**

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|» status|string|false|none|none|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Cluster membership list

<a id="opIdlistMembers"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/members \
  -H 'Accept: application/json'

```

```http
GET http://127.0.0.1:9001/members HTTP/1.1
Host: 127.0.0.1:9001
Accept: application/json

```

```javascript

const headers = {
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/members',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'application/json'
}

result = RestClient.get 'http://127.0.0.1:9001/members',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'application/json'
}

r = requests.get('http://127.0.0.1:9001/members', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/members', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/members");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/members", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /members`

Returns current active leader, voters, learners, and peer network endpoints.

> Example responses

> 200 Response

```json
{
  "leader_id": 1,
  "term": 4,
  "conf_rev": 3,
  "voters": [
    1,
    2,
    3
  ],
  "learners": [],
  "peers": {
    "1": "127.0.0.1:8001",
    "2": "127.0.0.1:8002",
    "3": "127.0.0.1:8003"
  },
  "peer_health": {
    "2": true,
    "3": true
  },
  "memory_used_bytes": 1048576,
  "memory_max_bytes": 536870912,
  "eviction_policy": "reject"
}
```

<h3 id="cluster-membership-list-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Cluster membership status|[MembersResponse](#schemamembersresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|200|X-Kairo-Leader-Id|integer||Node ID of the currently acknowledged Raft leader.|
|200|X-Kairo-Term|integer||Current monotonic Raft election term.|
|200|X-Kairo-Conf-Rev|integer||Monotonic configuration revision counter for cluster topology.|
|200|X-Kairo-Active-Peers|string||Comma-separated list of active peer IDs currently reachable by the leader.|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Add learner node to cluster

<a id="opIdaddMember"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/member/add \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/member/add HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "id": 4,
  "addr": "127.0.0.1:8004"
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/member/add',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/member/add',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/member/add', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/member/add', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/member/add");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/member/add", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /member/add`

Adds a non-voting learner node to catch up on log replication prior to voter promotion.

> Body parameter

```json
{
  "id": 4,
  "addr": "127.0.0.1:8004"
}
```

<h3 id="add-learner-node-to-cluster-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|[MemberAddRequest](#schemamemberaddrequest)|true|none|

> Example responses

> 200 Response

```json
{
  "status": "learner_added",
  "node_id": 4
}
```

<h3 id="add-learner-node-to-cluster-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Learner node successfully added|Inline|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Invalid node ID or address|[ErrorResponse](#schemaerrorresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|409|[Conflict](https://tools.ietf.org/html/rfc7231#section-6.5.8)|Another membership change is pending commit or node already exists|[ErrorResponse](#schemaerrorresponse)|

<h3 id="add-learner-node-to-cluster-responseschema">Response Schema</h3>

Status Code **200**

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|» status|string|false|none|none|
|» node_id|integer|false|none|none|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Promote learner to voting member

<a id="opIdpromoteMember"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/member/promote \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/member/promote HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "id": 4
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/member/promote',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/member/promote',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/member/promote', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/member/promote', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/member/promote");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/member/promote", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /member/promote`

Promotes a fully caught-up learner node to a voting Raft quorum member.

> Body parameter

```json
{
  "id": 4
}
```

<h3 id="promote-learner-to-voting-member-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|[MemberIDRequest](#schemamemberidrequest)|true|none|

> Example responses

> 200 Response

```json
{
  "status": "promoted",
  "node_id": 4
}
```

<h3 id="promote-learner-to-voting-member-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Node promoted to voter|Inline|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Learner is not caught up with leader log yet|[ErrorResponse](#schemaerrorresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Learner node not found|[ErrorResponse](#schemaerrorresponse)|

<h3 id="promote-learner-to-voting-member-responseschema">Response Schema</h3>

Status Code **200**

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|» status|string|false|none|none|
|» node_id|integer|false|none|none|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Remove node from cluster

<a id="opIdremoveMember"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/member/remove \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/member/remove HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "id": 4
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/member/remove',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/member/remove',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/member/remove', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/member/remove', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/member/remove");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/member/remove", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /member/remove`

Demotes and removes a node from the cluster quorum.

> Body parameter

```json
{
  "id": 4
}
```

<h3 id="remove-node-from-cluster-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|[MemberIDRequest](#schemamemberidrequest)|true|none|

> Example responses

> 200 Response

```json
{
  "status": "removed",
  "node_id": 4
}
```

<h3 id="remove-node-from-cluster-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Node removed from cluster|Inline|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Node not found|[ErrorResponse](#schemaerrorresponse)|

<h3 id="remove-node-from-cluster-responseschema">Response Schema</h3>

Status Code **200**

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|» status|string|false|none|none|
|» node_id|integer|false|none|none|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Sorted half-open range query with pagination

<a id="opIdrangeKeys"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/range \
  -H 'Accept: application/json'

```

```http
GET http://127.0.0.1:9001/range HTTP/1.1
Host: 127.0.0.1:9001
Accept: application/json

```

```javascript

const headers = {
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/range',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'application/json'
}

result = RestClient.get 'http://127.0.0.1:9001/range',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'application/json'
}

r = requests.get('http://127.0.0.1:9001/range', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/range', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/range");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/range", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /range`

Returns lexicographically sorted entries in half-open `[start, end)` range as a
point-in-time atomic snapshot (linearizable by default; set `stale=true` for local reads).
Respects per-user RBAC prefix ACLs without leaking forbidden keys in `next_cursor`.

<h3 id="sorted-half-open-range-query-with-pagination-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|start|query|string|false|Inclusive lower bound key (empty starts from beginning)|
|end|query|string|false|Exclusive upper bound key (empty is unbounded)|
|limit|query|integer|false|Maximum number of keys to return per page|
|cursor|query|string|false|Exclusive resume cursor from previous page's `next_cursor`|
|keys_only|query|boolean|false|Omit values from response entries when `true`|
|stale|query|boolean|false|Read directly from local node memory without ReadIndex when `true`|
|encoding|query|string|false|Set to `base64` to return raw binary values as `value_base64`|

#### Enumerated Values

|Parameter|Value|
|---|---|
|encoding|utf8|
|encoding|base64|

> Example responses

> 200 Response

```json
{
  "kvs": [
    {}
  ],
  "mod_revision": 0,
  "more": true,
  "next_cursor": "string"
}
```

<h3 id="sorted-half-open-range-query-with-pagination-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Sorted range page|Inline|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Invalid query parameter|[ErrorResponse](#schemaerrorresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Forbidden by key-prefix ACL|[ErrorResponse](#schemaerrorresponse)|

<h3 id="sorted-half-open-range-query-with-pagination-responseschema">Response Schema</h3>

Status Code **200**

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|» kvs|[object]|false|none|none|
|» mod_revision|integer(int64)|false|none|none|
|» more|boolean|false|none|none|
|» next_cursor|string|false|none|none|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Atomic multi-key transaction (If / Then / Else)

<a id="opIdexecuteTxn"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/txn \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/txn HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "if": [
    {}
  ],
  "then": [
    {}
  ],
  "else": [
    {}
  ]
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/txn',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/txn',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/txn', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/txn', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/txn");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/txn", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /txn`

Evaluates all `if` predicates against the same committed Raft revision and atomically
executes either the `then` or `else` branch in a single Raft log entry.

> Body parameter

```json
{
  "if": [
    {}
  ],
  "then": [
    {}
  ],
  "else": [
    {}
  ]
}
```

<h3 id="atomic-multi-key-transaction-(if-/-then-/-else)-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|object|true|none|
|» if|body|[object]|false|none|
|» then|body|[object]|false|none|
|» else|body|[object]|false|none|

> Example responses

> 200 Response

```json
{
  "succeeded": true,
  "revision": 0,
  "results": [
    {}
  ]
}
```

<h3 id="atomic-multi-key-transaction-(if-/-then-/-else)-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Transaction committed|Inline|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Invalid transaction payload|[ErrorResponse](#schemaerrorresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Forbidden by RBAC ACL|[ErrorResponse](#schemaerrorresponse)|
|409|[Conflict](https://tools.ietf.org/html/rfc7231#section-6.5.8)|CAS version mismatch inside branch|[ErrorResponse](#schemaerrorresponse)|

<h3 id="atomic-multi-key-transaction-(if-/-then-/-else)-responseschema">Response Schema</h3>

Status Code **200**

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|» succeeded|boolean|false|none|none|
|» revision|integer(int64)|false|none|none|
|» results|[object]|false|none|none|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Grant a distributed lease

<a id="opIdgrantLease"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/lease/grant \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/lease/grant HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "ttl_ms": 1
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/lease/grant',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/lease/grant',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/lease/grant', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/lease/grant', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/lease/grant");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/lease/grant", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /lease/grant`

Creates a Raft-replicated distributed lease with a monotonic ID and TTL in milliseconds. Requires `readwrite` or `admin` role.

> Body parameter

```json
{
  "ttl_ms": 1
}
```

<h3 id="grant-a-distributed-lease-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|object|true|none|
|» ttl_ms|body|integer(int64)|true|none|

> Example responses

> 200 Response

```json
{
  "lease_id": 0,
  "ttl_ms": 0,
  "expires_at": 0
}
```

<h3 id="grant-a-distributed-lease-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Lease granted|Inline|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Invalid ttl_ms|[ErrorResponse](#schemaerrorresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Forbidden (readonly role cannot manage leases)|[ErrorResponse](#schemaerrorresponse)|

<h3 id="grant-a-distributed-lease-responseschema">Response Schema</h3>

Status Code **200**

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|» lease_id|integer(int64)|false|none|none|
|» ttl_ms|integer(int64)|false|none|none|
|» expires_at|integer(int64)|false|none|none|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Renew an active distributed lease

<a id="opIdkeepAliveLease"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/lease/keepalive \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/lease/keepalive HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "lease_id": 0
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/lease/keepalive',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/lease/keepalive',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/lease/keepalive', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/lease/keepalive', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/lease/keepalive");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/lease/keepalive", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /lease/keepalive`

Refreshes the expiration timestamp of an existing lease via Raft consensus. Requires `readwrite` or `admin` role.

> Body parameter

```json
{
  "lease_id": 0
}
```

<h3 id="renew-an-active-distributed-lease-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|object|true|none|
|» lease_id|body|integer(int64)|true|none|

> Example responses

> 200 Response

```json
{}
```

<h3 id="renew-an-active-distributed-lease-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Lease renewed|Inline|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Forbidden|[ErrorResponse](#schemaerrorresponse)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Lease not found|[ErrorResponse](#schemaerrorresponse)|

<h3 id="renew-an-active-distributed-lease-responseschema">Response Schema</h3>

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Revoke a distributed lease and delete attached keys

<a id="opIdrevokeLease"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/lease/revoke \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/lease/revoke HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "lease_id": 0
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/lease/revoke',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/lease/revoke',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/lease/revoke', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/lease/revoke', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/lease/revoke");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/lease/revoke", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /lease/revoke`

Atomically removes the lease and deletes all attached keys in deterministic sorted order. Requires `readwrite` or `admin` role.

> Body parameter

```json
{
  "lease_id": 0
}
```

<h3 id="revoke-a-distributed-lease-and-delete-attached-keys-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|object|true|none|
|» lease_id|body|integer(int64)|true|none|

> Example responses

> 200 Response

```json
{}
```

<h3 id="revoke-a-distributed-lease-and-delete-attached-keys-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Lease revoked|Inline|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Forbidden|[ErrorResponse](#schemaerrorresponse)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Lease not found|[ErrorResponse](#schemaerrorresponse)|

<h3 id="revoke-a-distributed-lease-and-delete-attached-keys-responseschema">Response Schema</h3>

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Download live CRC32C-verified snapshot backup

<a id="opIdhotBackup"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/backup \
  -H 'Accept: application/octet-stream'

```

```http
GET http://127.0.0.1:9001/backup HTTP/1.1
Host: 127.0.0.1:9001
Accept: application/octet-stream

```

```javascript

const headers = {
  'Accept':'application/octet-stream'
};

fetch('http://127.0.0.1:9001/backup',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'application/octet-stream'
}

result = RestClient.get 'http://127.0.0.1:9001/backup',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'application/octet-stream'
}

r = requests.get('http://127.0.0.1:9001/backup', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'application/octet-stream',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/backup', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/backup");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"application/octet-stream"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/backup", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /backup`

Streams a point-in-time `KSNP` snapshot envelope without blocking concurrent reads/writes. Admin only.

> Example responses

> 200 Response

> 401 Response

```json
{
  "error": "key not found"
}
```

<h3 id="download-live-crc32c-verified-snapshot-backup-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Binary KSNP snapshot payload|string|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Admin role required|[ErrorResponse](#schemaerrorresponse)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Gracefully transfer Raft leadership (Raft §3.10)

<a id="opIdtransferLeader"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/cluster/transfer-leader \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/cluster/transfer-leader HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "target_id": 0
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/cluster/transfer-leader',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/cluster/transfer-leader',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/cluster/transfer-leader', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/cluster/transfer-leader', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/cluster/transfer-leader");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/cluster/transfer-leader", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /cluster/transfer-leader`

Transfers leadership to `target_id` (or the most up-to-date voter if omitted) for zero-downtime rolling upgrades. Admin only.

> Body parameter

```json
{
  "target_id": 0
}
```

<h3 id="gracefully-transfer-raft-leadership-(raft-§3.10)-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|object|false|none|
|» target_id|body|integer|false|none|

> Example responses

> 200 Response

```json
{}
```

<h3 id="gracefully-transfer-raft-leadership-(raft-§3.10)-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Leadership transfer initiated|Inline|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Admin role required|[ErrorResponse](#schemaerrorresponse)|

<h3 id="gracefully-transfer-raft-leadership-(raft-§3.10)-responseschema">Response Schema</h3>

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## List RBAC users

<a id="opIdlistAuthUsers"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/auth/users \
  -H 'Accept: application/json'

```

```http
GET http://127.0.0.1:9001/auth/users HTTP/1.1
Host: 127.0.0.1:9001
Accept: application/json

```

```javascript

const headers = {
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/auth/users',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'application/json'
}

result = RestClient.get 'http://127.0.0.1:9001/auth/users',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'application/json'
}

r = requests.get('http://127.0.0.1:9001/auth/users', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/auth/users', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/auth/users");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/auth/users", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /auth/users`

Returns safe user metadata (roles and prefix ACLs, never password hashes). Admin only.

> Example responses

> 200 Response

```json
{}
```

<h3 id="list-rbac-users-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|List of users|Inline|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Admin role required|[ErrorResponse](#schemaerrorresponse)|

<h3 id="list-rbac-users-responseschema">Response Schema</h3>

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Create or update a Raft-replicated RBAC user

<a id="opIdupsertAuthUser"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/auth/users \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/auth/users HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "username": "string",
  "password": "string",
  "role": "admin",
  "prefixes": [
    "string"
  ]
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/auth/users',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/auth/users',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/auth/users', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/auth/users', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/auth/users");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/auth/users", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /auth/users`

Hashes password with Argon2id (bounded by global concurrency semaphore) and replicates the user across all Raft nodes. Admin only.

> Body parameter

```json
{
  "username": "string",
  "password": "string",
  "role": "admin",
  "prefixes": [
    "string"
  ]
}
```

<h3 id="create-or-update-a-raft-replicated-rbac-user-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|object|true|none|
|» username|body|string|true|none|
|» password|body|string|true|none|
|» role|body|string|true|none|
|» prefixes|body|[string]|false|none|

#### Enumerated Values

|Parameter|Value|
|---|---|
|» role|admin|
|» role|readwrite|
|» role|readonly|

> Example responses

> 200 Response

```json
{}
```

<h3 id="create-or-update-a-raft-replicated-rbac-user-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|User replicated across cluster|Inline|
|400|[Bad Request](https://tools.ietf.org/html/rfc7231#section-6.5.1)|Invalid user payload|[ErrorResponse](#schemaerrorresponse)|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Admin role required|[ErrorResponse](#schemaerrorresponse)|
|429|[Too Many Requests](https://tools.ietf.org/html/rfc6585#section-4)|Argon2id concurrency semaphore saturated|[ErrorResponse](#schemaerrorresponse)|

<h3 id="create-or-update-a-raft-replicated-rbac-user-responseschema">Response Schema</h3>

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Delete a Raft-replicated RBAC user

<a id="opIddeleteAuthUser"></a>

> Code samples

```shell
# You can also use wget
curl -X DELETE http://127.0.0.1:9001/auth/users \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
DELETE http://127.0.0.1:9001/auth/users HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "username": "string"
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/auth/users',
{
  method: 'DELETE',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.delete 'http://127.0.0.1:9001/auth/users',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.delete('http://127.0.0.1:9001/auth/users', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('DELETE','http://127.0.0.1:9001/auth/users', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/auth/users");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("DELETE");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("DELETE", "http://127.0.0.1:9001/auth/users", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`DELETE /auth/users`

Removes a non-root user and replicates the deletion across all Raft nodes. Admin only.

> Body parameter

```json
{
  "username": "string"
}
```

<h3 id="delete-a-raft-replicated-rbac-user-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|object|true|none|
|» username|body|string|true|none|

> Example responses

> 200 Response

```json
{}
```

<h3 id="delete-a-raft-replicated-rbac-user-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|User deleted across cluster|Inline|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Admin role required|[ErrorResponse](#schemaerrorresponse)|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|User not found|[ErrorResponse](#schemaerrorresponse)|

<h3 id="delete-a-raft-replicated-rbac-user-responseschema">Response Schema</h3>

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Rotate a user password across the cluster

<a id="opIdrotateAuthPassword"></a>

> Code samples

```shell
# You can also use wget
curl -X POST http://127.0.0.1:9001/auth/rotate \
  -H 'Content-Type: application/json' \
  -H 'Accept: application/json'

```

```http
POST http://127.0.0.1:9001/auth/rotate HTTP/1.1
Host: 127.0.0.1:9001
Content-Type: application/json
Accept: application/json

```

```javascript
const inputBody = '{
  "username": "string",
  "new_password": "string"
}';
const headers = {
  'Content-Type':'application/json',
  'Accept':'application/json'
};

fetch('http://127.0.0.1:9001/auth/rotate',
{
  method: 'POST',
  body: inputBody,
  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Content-Type' => 'application/json',
  'Accept' => 'application/json'
}

result = RestClient.post 'http://127.0.0.1:9001/auth/rotate',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Content-Type': 'application/json',
  'Accept': 'application/json'
}

r = requests.post('http://127.0.0.1:9001/auth/rotate', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Content-Type' => 'application/json',
    'Accept' => 'application/json',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('POST','http://127.0.0.1:9001/auth/rotate', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/auth/rotate");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("POST");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Content-Type": []string{"application/json"},
        "Accept": []string{"application/json"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("POST", "http://127.0.0.1:9001/auth/rotate", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`POST /auth/rotate`

Updates a user's Argon2id password hash and replicates it across all Raft nodes. Admin only.

> Body parameter

```json
{
  "username": "string",
  "new_password": "string"
}
```

<h3 id="rotate-a-user-password-across-the-cluster-parameters">Parameters</h3>

|Name|In|Type|Required|Description|
|---|---|---|---|---|
|body|body|object|true|none|
|» username|body|string|false|none|
|» new_password|body|string|true|none|

> Example responses

> 200 Response

```json
{}
```

<h3 id="rotate-a-user-password-across-the-cluster-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Password rotated across cluster|Inline|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Admin role required|[ErrorResponse](#schemaerrorresponse)|
|429|[Too Many Requests](https://tools.ietf.org/html/rfc6585#section-4)|Argon2id concurrency semaphore saturated|[ErrorResponse](#schemaerrorresponse)|

<h3 id="rotate-a-user-password-across-the-cluster-responseschema">Response Schema</h3>

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Prometheus metrics exposition

<a id="opIdgetMetrics"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/metrics \
  -H 'Accept: text/plain'

```

```http
GET http://127.0.0.1:9001/metrics HTTP/1.1
Host: 127.0.0.1:9001
Accept: text/plain

```

```javascript

const headers = {
  'Accept':'text/plain'
};

fetch('http://127.0.0.1:9001/metrics',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'text/plain'
}

result = RestClient.get 'http://127.0.0.1:9001/metrics',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'text/plain'
}

r = requests.get('http://127.0.0.1:9001/metrics', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'text/plain',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/metrics', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/metrics");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"text/plain"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/metrics", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /metrics`

Exposes Raft consensus, WAL fsync latency, replication apply lag, auth/Argon2id saturation, HTTP/KRP1 throughput, and Go runtime memory metrics in Prometheus text format (0.0.4).

> Example responses

> 200 Response

```
"string"
```

> 401 Response

```json
{
  "error": "key not found"
}
```

<h3 id="prometheus-metrics-exposition-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|Prometheus text exposition payload|string|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|405|[Method Not Allowed](https://tools.ietf.org/html/rfc7231#section-6.5.5)|Method not allowed|[ErrorResponse](#schemaerrorresponse)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Go runtime pprof profiling index (Admin only)

<a id="opIdgetPprofIndex"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/debug/pprof \
  -H 'Accept: text/plain'

```

```http
GET http://127.0.0.1:9001/debug/pprof HTTP/1.1
Host: 127.0.0.1:9001
Accept: text/plain

```

```javascript

const headers = {
  'Accept':'text/plain'
};

fetch('http://127.0.0.1:9001/debug/pprof',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'text/plain'
}

result = RestClient.get 'http://127.0.0.1:9001/debug/pprof',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'text/plain'
}

r = requests.get('http://127.0.0.1:9001/debug/pprof', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'text/plain',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/debug/pprof', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/debug/pprof");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"text/plain"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/debug/pprof", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /debug/pprof`

Serves Go runtime profiling endpoints (`/debug/pprof/`, `profile`, `heap`, `goroutine`, `trace`, `cmdline`, `symbol`). Restricted to authenticated `admin` users.

> Example responses

> 200 Response

```
"string"
```

> 401 Response

```json
{
  "error": "key not found"
}
```

<h3 id="go-runtime-pprof-profiling-index-(admin-only)-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|pprof profiling output|string|
|401|[Unauthorized](https://tools.ietf.org/html/rfc7235#section-3.1)|Missing or invalid HTTP Basic Authentication credentials|[ErrorResponse](#schemaerrorresponse)|
|403|[Forbidden](https://tools.ietf.org/html/rfc7231#section-6.5.3)|Admin role required|[ErrorResponse](#schemaerrorresponse)|

### Response Headers

|Status|Header|Type|Format|Description|
|---|---|---|---|---|
|401|WWW-Authenticate|string||none|

<aside class="warning">
To perform this operation, you must be authenticated by means of one of the following methods:
basicAuth
</aside>

## Interactive API documentation (Scalar)

<a id="opIdgetApiDocs"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/docs \
  -H 'Accept: text/html'

```

```http
GET http://127.0.0.1:9001/docs HTTP/1.1
Host: 127.0.0.1:9001
Accept: text/html

```

```javascript

const headers = {
  'Accept':'text/html'
};

fetch('http://127.0.0.1:9001/docs',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'text/html'
}

result = RestClient.get 'http://127.0.0.1:9001/docs',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'text/html'
}

r = requests.get('http://127.0.0.1:9001/docs', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'text/html',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/docs', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/docs");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"text/html"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/docs", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /docs`

Serves interactive API reference UI rendered with Scalar. Bypasses authentication.

> Example responses

> 200 Response

```
"string"
```

> 404 Response

```json
{
  "error": "key not found"
}
```

<h3 id="interactive-api-documentation-(scalar)-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|HTML API Reference documentation|string|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Documentation page not found|[ErrorResponse](#schemaerrorresponse)|

<aside class="success">
This operation does not require authentication
</aside>

## Raw OpenAPI 3.1 specification

<a id="opIdgetOpenApiSpec"></a>

> Code samples

```shell
# You can also use wget
curl -X GET http://127.0.0.1:9001/openapi.yaml \
  -H 'Accept: text/yaml'

```

```http
GET http://127.0.0.1:9001/openapi.yaml HTTP/1.1
Host: 127.0.0.1:9001
Accept: text/yaml

```

```javascript

const headers = {
  'Accept':'text/yaml'
};

fetch('http://127.0.0.1:9001/openapi.yaml',
{
  method: 'GET',

  headers: headers
})
.then(function(res) {
    return res.json();
}).then(function(body) {
    console.log(body);
});

```

```ruby
require 'rest-client'
require 'json'

headers = {
  'Accept' => 'text/yaml'
}

result = RestClient.get 'http://127.0.0.1:9001/openapi.yaml',
  params: {
  }, headers: headers

p JSON.parse(result)

```

```python
import requests
headers = {
  'Accept': 'text/yaml'
}

r = requests.get('http://127.0.0.1:9001/openapi.yaml', headers = headers)

print(r.json())

```

```php
<?php

require 'vendor/autoload.php';

$headers = array(
    'Accept' => 'text/yaml',
);

$client = new \GuzzleHttp\Client();

// Define array of request body.
$request_body = array();

try {
    $response = $client->request('GET','http://127.0.0.1:9001/openapi.yaml', array(
        'headers' => $headers,
        'json' => $request_body,
       )
    );
    print_r($response->getBody()->getContents());
 }
 catch (\GuzzleHttp\Exception\BadResponseException $e) {
    // handle exception or api errors.
    print_r($e->getMessage());
 }

 // ...

```

```java
URL obj = new URL("http://127.0.0.1:9001/openapi.yaml");
HttpURLConnection con = (HttpURLConnection) obj.openConnection();
con.setRequestMethod("GET");
int responseCode = con.getResponseCode();
BufferedReader in = new BufferedReader(
    new InputStreamReader(con.getInputStream()));
String inputLine;
StringBuffer response = new StringBuffer();
while ((inputLine = in.readLine()) != null) {
    response.append(inputLine);
}
in.close();
System.out.println(response.toString());

```

```go
package main

import (
       "bytes"
       "net/http"
)

func main() {

    headers := map[string][]string{
        "Accept": []string{"text/yaml"},
    }

    data := bytes.NewBuffer([]byte{jsonReq})
    req, err := http.NewRequest("GET", "http://127.0.0.1:9001/openapi.yaml", data)
    req.Header = headers

    client := &http.Client{}
    resp, err := client.Do(req)
    // ...
}

```

`GET /openapi.yaml`

Serves this raw OpenAPI specification in YAML format. Bypasses authentication.

> Example responses

> 200 Response

> 404 Response

```json
{
  "error": "key not found"
}
```

<h3 id="raw-openapi-3.1-specification-responses">Responses</h3>

|Status|Meaning|Description|Schema|
|---|---|---|---|
|200|[OK](https://tools.ietf.org/html/rfc7231#section-6.3.1)|OpenAPI 3.1 YAML document|string|
|404|[Not Found](https://tools.ietf.org/html/rfc7231#section-6.5.4)|Specification not found|[ErrorResponse](#schemaerrorresponse)|

<aside class="success">
This operation does not require authentication
</aside>

# Schemas

<h2 id="tocS_Item">Item</h2>
<!-- backwards compatibility -->
<a id="schemaitem"></a>
<a id="schema_Item"></a>
<a id="tocSitem"></a>
<a id="tocsitem"></a>

```json
{
  "key": "configs/cluster-name",
  "value": "us-east-prod",
  "version": 1,
  "mod_revision": 42
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|key|string|true|none|none|
|value|string|true|none|none|
|version|integer|true|none|Per-key mutation counter. Increments monotonically on every mutation of this specific key.|
|mod_revision|integer|true|none|Global monotonic cluster revision at the time of modification.|

<h2 id="tocS_PutRequest">PutRequest</h2>
<!-- backwards compatibility -->
<a id="schemaputrequest"></a>
<a id="schema_PutRequest"></a>
<a id="tocSputrequest"></a>
<a id="tocsputrequest"></a>

```json
{
  "key": "configs/cluster-name",
  "value": "us-east-prod",
  "expected_version": 0
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|key|string|true|none|Unique key identifier.|
|value|string|true|none|Data payload.|
|expected_version|integer|false|none|Optional expected version for atomic Compare-And-Swap (CAS):<br>- `0`: Create key only if it does not already exist.<br>- `> 0`: Mutate key only if current version matches `expected_version`.<br>- `null` / omitted: Unconditional Put (upsert).|

<h2 id="tocS_PutResponse">PutResponse</h2>
<!-- backwards compatibility -->
<a id="schemaputresponse"></a>
<a id="schema_PutResponse"></a>
<a id="tocSputresponse"></a>
<a id="tocsputresponse"></a>

```json
{
  "status": "ok",
  "key": "configs/cluster-name",
  "value": "us-east-prod",
  "version": 2,
  "mod_revision": 43
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|status|string|true|none|none|
|key|string|true|none|none|
|value|string|true|none|none|
|version|integer|true|none|none|
|mod_revision|integer|true|none|none|

<h2 id="tocS_DeleteRequest">DeleteRequest</h2>
<!-- backwards compatibility -->
<a id="schemadeleterequest"></a>
<a id="schema_DeleteRequest"></a>
<a id="tocSdeleterequest"></a>
<a id="tocsdeleterequest"></a>

```json
{
  "key": "configs/cluster-name"
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|key|string|true|none|none|

<h2 id="tocS_DeleteResponse">DeleteResponse</h2>
<!-- backwards compatibility -->
<a id="schemadeleteresponse"></a>
<a id="schema_DeleteResponse"></a>
<a id="tocSdeleteresponse"></a>
<a id="tocsdeleteresponse"></a>

```json
{
  "status": "deleted",
  "key": "configs/cluster-name",
  "value": "us-east-prod",
  "version": 3,
  "mod_revision": 44
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|status|string|true|none|none|
|key|string|true|none|none|
|value|string|true|none|none|
|version|integer|true|none|none|
|mod_revision|integer|true|none|none|

<h2 id="tocS_WatchEvent">WatchEvent</h2>
<!-- backwards compatibility -->
<a id="schemawatchevent"></a>
<a id="schema_WatchEvent"></a>
<a id="tocSwatchevent"></a>
<a id="tocswatchevent"></a>

```json
{
  "type": "PUT",
  "key": "configs/cluster-name",
  "value": "us-east-prod",
  "prev_value": "us-east-staging",
  "version": 2,
  "mod_revision": 43
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|type|string|true|none|none|
|key|string|true|none|none|
|value|string|false|none|none|
|prev_value|string|false|none|none|
|version|integer|true|none|none|
|mod_revision|integer|true|none|none|

#### Enumerated Values

|Property|Value|
|---|---|
|type|PUT|
|type|DELETE|
|type|PROGRESS|
|type|SYNC|
|type|ERROR|

<h2 id="tocS_ClusterEvent">ClusterEvent</h2>
<!-- backwards compatibility -->
<a id="schemaclusterevent"></a>
<a id="schema_ClusterEvent"></a>
<a id="tocSclusterevent"></a>
<a id="tocsclusterevent"></a>

```json
{
  "type": "leader_change",
  "leader_id": 1,
  "term": 4,
  "conf_rev": 3,
  "peers": {
    "1": "127.0.0.1:8001",
    "2": "127.0.0.1:8002",
    "3": "127.0.0.1:8003"
  }
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|type|string|true|none|none|
|leader_id|integer|false|none|none|
|term|integer|true|none|none|
|conf_rev|integer|true|none|none|
|peers|object|false|none|none|
|» **additionalProperties**|string|false|none|none|

#### Enumerated Values

|Property|Value|
|---|---|
|type|init|
|type|leader_change|
|type|peer_state|
|type|conf_change|

<h2 id="tocS_StatusResponse">StatusResponse</h2>
<!-- backwards compatibility -->
<a id="schemastatusresponse"></a>
<a id="schema_StatusResponse"></a>
<a id="tocSstatusresponse"></a>
<a id="tocsstatusresponse"></a>

```json
{
  "node_id": 1,
  "role": "Leader",
  "term": 4,
  "leader_id": 1,
  "conf_rev": 3,
  "peer_health": {
    "2": true,
    "3": true
  },
  "memory_used_bytes": 1048576,
  "memory_max_bytes": 536870912,
  "eviction_policy": "reject"
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|node_id|integer|true|none|none|
|role|string|true|none|none|
|term|integer|true|none|none|
|leader_id|integer|true|none|none|
|conf_rev|integer|true|none|none|
|peer_health|object|true|none|none|
|» **additionalProperties**|boolean|false|none|none|
|memory_used_bytes|integer|false|none|Total tracked in-memory footprint of all keys and values in bytes.|
|memory_max_bytes|integer|false|none|Configured memory limit in bytes (0 for unlimited).|
|eviction_policy|string|false|none|Eviction policy active when memory quota is exhausted.|

#### Enumerated Values

|Property|Value|
|---|---|
|role|Follower|
|role|Candidate|
|role|Leader|
|role|Learner|
|eviction_policy|reject|
|eviction_policy|lru|

<h2 id="tocS_MembersResponse">MembersResponse</h2>
<!-- backwards compatibility -->
<a id="schemamembersresponse"></a>
<a id="schema_MembersResponse"></a>
<a id="tocSmembersresponse"></a>
<a id="tocsmembersresponse"></a>

```json
{
  "leader_id": 1,
  "term": 4,
  "conf_rev": 3,
  "voters": [
    1,
    2,
    3
  ],
  "learners": [],
  "peers": {
    "1": "127.0.0.1:8001",
    "2": "127.0.0.1:8002",
    "3": "127.0.0.1:8003"
  },
  "peer_health": {
    "2": true,
    "3": true
  },
  "memory_used_bytes": 1048576,
  "memory_max_bytes": 536870912,
  "eviction_policy": "reject"
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|leader_id|integer|true|none|none|
|term|integer|true|none|none|
|conf_rev|integer|true|none|none|
|voters|[integer]|true|none|none|
|learners|[integer]|true|none|none|
|peers|object|true|none|none|
|» **additionalProperties**|string|false|none|none|
|peer_health|object|true|none|none|
|» **additionalProperties**|boolean|false|none|none|
|memory_used_bytes|integer|false|none|Total tracked in-memory footprint of all keys and values in bytes.|
|memory_max_bytes|integer|false|none|Configured memory limit in bytes (0 for unlimited).|
|eviction_policy|string|false|none|Eviction policy active when memory quota is exhausted.|

#### Enumerated Values

|Property|Value|
|---|---|
|eviction_policy|reject|
|eviction_policy|lru|

<h2 id="tocS_MemberAddRequest">MemberAddRequest</h2>
<!-- backwards compatibility -->
<a id="schemamemberaddrequest"></a>
<a id="schema_MemberAddRequest"></a>
<a id="tocSmemberaddrequest"></a>
<a id="tocsmemberaddrequest"></a>

```json
{
  "id": 4,
  "addr": "127.0.0.1:8004"
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|id|integer|true|none|Unique positive node ID.|
|addr|string|true|none|Internal Raft transport address (host:port).|

<h2 id="tocS_MemberIDRequest">MemberIDRequest</h2>
<!-- backwards compatibility -->
<a id="schemamemberidrequest"></a>
<a id="schema_MemberIDRequest"></a>
<a id="tocSmemberidrequest"></a>
<a id="tocsmemberidrequest"></a>

```json
{
  "id": 4
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|id|integer|true|none|none|

<h2 id="tocS_ErrorResponse">ErrorResponse</h2>
<!-- backwards compatibility -->
<a id="schemaerrorresponse"></a>
<a id="schema_ErrorResponse"></a>
<a id="tocSerrorresponse"></a>
<a id="tocserrorresponse"></a>

```json
{
  "error": "key not found"
}

```

### Properties

|Name|Type|Required|Restrictions|Description|
|---|---|---|---|---|
|error|string|true|none|none|

