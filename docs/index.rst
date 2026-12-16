PyWebTransport
==============

*An async-native WebTransport stack*

Overview
--------

**PyWebTransport** implements WebTransport over HTTP/3. It provides a deterministic state machine for streams and
datagrams, and delivers peer-initiated connections, sessions, and streams through asynchronous iterators.

Features
--------

- **Sans-I/O Architecture**: Ownership-driven Rust state machine and autonomous threaded reactor.
- **Transport Primitives**: Full implementation of bidirectional streams, unidirectional streams, and unreliable
  datagrams.

Interoperability
----------------

Infrastructure
~~~~~~~~~~~~~~

- `Public Instance <https://interop.wtransport.org>`__: ``https://interop.wtransport.org``, *Native Dual-Stack*
- `Container Image <https://github.com/wtransport/pywebtransport/pkgs/container/interop-server>`__:
  ``ghcr.io/wtransport/interop-server:latest``, *UDP Port 4433*

Endpoints
~~~~~~~~~

- **/echo**: Bidirectional stream and datagram reflection.
- **/stats**: Current session statistics and negotiated parameters.
- **/webtransport/devious-baton**: Devious Baton protocol state transition validation.

Community
---------

- `GitHub <https://github.com/wtransport/pywebtransport>`__: Source code and issue tracker.
- `PyPI <https://pypi.org/project/pywebtransport/>`__: Package distribution.

License
-------

Distributed under the terms of the Apache License 2.0. See
`LICENSE <https://github.com/wtransport/pywebtransport/blob/main/LICENSE>`__ for details.

.. toctree::
   :hidden:
   :maxdepth: 1

   api-reference/client
   api-reference/config
   api-reference/connection
   api-reference/constants
   api-reference/events
   api-reference/exceptions
   api-reference/server
   api-reference/session
   api-reference/stream
   api-reference/types
   api-reference/utils
