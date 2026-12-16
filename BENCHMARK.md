# Performance Benchmarks

This document reports the performance characteristics of the `PyWebTransport` library. The benchmarks quantify the implementation overhead of the protocol stack—covering connection establishment, stream multiplexing, and datagram processing—isolated from physical network latency constraints.

## 1. Test Environment

The test configuration detailed below serves as the reference environment for all measurements presented in this document.

| Component            | Specification                                      |
| :------------------- | :------------------------------------------------- |
| **Library Version**  | `PyWebTransport v0.24.0` (Ref: `HEAD`)             |
| **Python Runtime**   | CPython 3.14.11                                    |
| **Rust Compiler**    | rustc 1.100.1                                      |
| **Cryptography**     | `rustls` v0.23.49 (aws-lc-rs)                      |
| **Test Suite**       | `pytest-benchmark`                                 |
| **OS / Kernel**      | Debian 13.8 / Linux 6.12.121                       |
| **CPU Architecture** | x86-64                                             |
| **CPU Scaling**      | Dual-threaded (GIL-bound Loop + Dedicated Reactor) |
| **vCPU Allocation**  | 4 Cores                                            |
| **Memory**           | 8 GB                                               |
| **Platform**         | OSU Open Source Lab OpenStack (Multi-Tenant)       |

## 2. Methodology

The following methodologies are enforced to ensure result reproducibility:

- **Garbage Collection**: Measurements incorporate Python garbage collection overhead to reflect production runtime characteristics.
- **Process Isolation**: Client and server processes are restarted for each test module.
- **Warm-up Phase**: Five warm-up rounds precede each timed measurement to exclude one-time initialization costs.
- **Measurement Metrics**:
  - **Latency**: Metrics include Minimum, Median (p50), and Maximum values.
  - **Throughput**: Reported as the mean sustained data transfer rate.
  - **Overhead**: Application logging is disabled (`CRITICAL` level) to eliminate I/O blocking.

## 3. Stream Throughput

This section details the sustained goodput over reliable WebTransport streams, utilizing a 100 MB payload per stream.

| Scenario     | Result        |
| :----------- | :------------ |
| **Upload**   | `571.77` MB/s |
| **Download** | `581.78` MB/s |
| **Duplex**   | `428.86` MB/s |

## 4. Latency & RTT

This section measures the Round-Trip Time (RTT) for application-layer interactions under the methodology defined in Section 2.

| Metric                          | Min       | Median (p50) | Max       |
| :------------------------------ | :-------- | :----------- | :-------- |
| **Handshake** (Connect → Ready) | `1.60` ms | `2.00` ms    | `2.60` ms |
| **Request-Response** (64 B)     | `0.66` ms | `0.82` ms    | `1.95` ms |
| **Request-Response** (1 KB)     | `0.66` ms | `0.83` ms    | `1.89` ms |
| **Datagram RTT**                | `0.23` ms | `0.26` ms    | `1.97` ms |

## 5. Concurrency & Multiplexing

This section evaluates stream multiplexing within a single session and concurrent connection establishment.

| Metric              | Result                   | Description                                                                |
| :------------------ | :----------------------- | :------------------------------------------------------------------------- |
| **Stream Rate**     | `3,535.33` streams/s     | Measures streams per second with 20 concurrent streams using 64 KB payload |
| **Connection Rate** | `1,164.55` connections/s | Measures connections per second sustaining 50 concurrent handshakes        |

## 6. Datagram Performance

This section measures the packet processing rate for unreliable datagrams (HTTP/3 Datagrams).

| Metric        | Result                  | Description                                                              |
| :------------ | :---------------------- | :----------------------------------------------------------------------- |
| **Send Rate** | `70,392.12` datagrams/s | Measures datagrams per second using 64 B payload in a non-blocking burst |

## 7. Resource Utilization

This section measures the system memory footprint per connection in a steady, idle state.

| Metric                         | Result     |
| :----------------------------- | :--------- |
| **Memory per Idle Connection** | `61.51` KB |
