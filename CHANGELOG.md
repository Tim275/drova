# Changelog

## [0.25.0](https://github.com/Tim275/drova/compare/v0.24.1...v0.25.0) (2026-12-28)


### Features

* expose circuit breaker state ([#342](https://github.com/Tim275/drova/issues/342)) ([df4e5cd](https://github.com/Tim275/drova/commit/df4e5cdcfe23c148f24f1d30ef5696a2ef793aa3))
* trace all gateway endpoints ([#340](https://github.com/Tim275/drova/issues/340)) ([3be5895](https://github.com/Tim275/drova/commit/3be589534c3608b5eb536d8ffd327efdb6c69d4b))


### Bug Fixes

* harden all services ([#387](https://github.com/Tim275/drova/issues/387)) ([dc71eaf](https://github.com/Tim275/drova/commit/dc71eaf9ad697652b85ba87a91d70363e0d1c7ff))
* patch go vulnerabilities ([#370](https://github.com/Tim275/drova/issues/370)) ([d3b51c1](https://github.com/Tim275/drova/commit/d3b51c1a7787aa3d83b6a9d68ab10b76adc17e6a))
* silent data loss ([#388](https://github.com/Tim275/drova/issues/388)) ([8bfb4d9](https://github.com/Tim275/drova/commit/8bfb4d947b53a3608d7e03fd35ac092314dde5da))
* survive kafka outages ([#389](https://github.com/Tim275/drova/issues/389)) ([a081d98](https://github.com/Tim275/drova/commit/a081d98a8b489aecef03a7a59ec36623467acd96))
* trip error codes ([#391](https://github.com/Tim275/drova/issues/391)) ([8ab9c1a](https://github.com/Tim275/drova/commit/8ab9c1aab9ab04a18dd8f03315279d6d92112bcf))
* zap scans all routes ([#390](https://github.com/Tim275/drova/issues/390)) ([ba44d50](https://github.com/Tim275/drova/commit/ba44d5066eaa667a9e9992ba694c9d0138f8fec2))

## [0.24.1](https://github.com/Tim275/drova/compare/v0.24.0...v0.24.1) (2026-09-11)


### Bug Fixes

* bump go toolchain and x/crypto ([#336](https://github.com/Tim275/drova/issues/336)) ([5f54f7b](https://github.com/Tim275/drova/commit/5f54f7b99d29c7b3198a93332deb9f574832f1b0))
* set kafka span kinds ([#335](https://github.com/Tim275/drova/issues/335)) ([c993a33](https://github.com/Tim275/drova/commit/c993a33098cda42b15c508c990adb925769d60a5))

## [0.24.0](https://github.com/Tim275/drova/compare/v0.23.0...v0.24.0) (2026-09-01)


### Features

* add db and cache tracing ([#318](https://github.com/Tim275/drova/issues/318)) ([afd5a45](https://github.com/Tim275/drova/commit/afd5a451371462f54a480d922e1a2238255abb8a))
* add pprof profiling endpoint ([#317](https://github.com/Tim275/drova/issues/317)) ([a094fc6](https://github.com/Tim275/drova/commit/a094fc6bdbd21fbfcc622ef63e8dd5e2f08bf768))


### Bug Fixes

* govulncheck only blocks fixable vulns ([#319](https://github.com/Tim275/drova/issues/319)) ([c904c15](https://github.com/Tim275/drova/commit/c904c1533d8cc1f5a72315bc13c0a4eeff463bdb))
* user-service proxy visibility ([#330](https://github.com/Tim275/drova/issues/330)) ([4ccc281](https://github.com/Tim275/drova/commit/4ccc281ff706e4d27dc8eb82014d0ba61bfbbde4))

## [0.23.0](https://github.com/Tim275/drova/compare/v0.22.15...v0.23.0) (2026-07-22)


### Features

* mail send metric ([#310](https://github.com/Tim275/drova/issues/310)) ([b17be45](https://github.com/Tim275/drova/commit/b17be45faf738c56b0ae15055c7a0b8d7039a3b5))

## [0.22.15](https://github.com/Tim275/drova/compare/v0.22.14...v0.22.15) (2026-07-22)


### Bug Fixes

* **deps:** update nginxinc/nginx-unprivileged:stable-alpine3.23 docker digest to b3f2436 ([#286](https://github.com/Tim275/drova/issues/286)) ([47fd4ba](https://github.com/Tim275/drova/commit/47fd4ba3b4e7c77acbffbe71964499f0216e7d49))
* english activation mail ([#308](https://github.com/Tim275/drova/issues/308)) ([f179fba](https://github.com/Tim275/drova/commit/f179fbab949dc00805bd4959f273fa9fb02d6379))
* kafka producer acks=all ([#290](https://github.com/Tim275/drova/issues/290)) ([0c0b10e](https://github.com/Tim275/drova/commit/0c0b10eb088f7b48896d7a1521e708e92a8193b3))
* security bumps ([#309](https://github.com/Tim275/drova/issues/309)) ([a137b93](https://github.com/Tim275/drova/commit/a137b9370163c8a7c4c2b5e663d6018eb6f6dd2f))

## [0.22.14](https://github.com/Tim275/drova/compare/v0.22.13...v0.22.14) (2026-07-21)


### Bug Fixes

* cosign legacy signature format ([#289](https://github.com/Tim275/drova/issues/289)) ([dd4a727](https://github.com/Tim275/drova/commit/dd4a727352f5f0fd335ba8a88909210dddc1a0c1))

## [0.22.13](https://github.com/Tim275/drova/compare/v0.22.12...v0.22.13) (2026-07-20)


### Bug Fixes

* migration retry on db blip ([#288](https://github.com/Tim275/drova/issues/288)) ([5ddc270](https://github.com/Tim275/drova/commit/5ddc2703ceb9a4045c1ef8a129db4fd4892b1e51))

## [0.22.12](https://github.com/Tim275/drova/compare/v0.22.11...v0.22.12) (2026-07-20)


### Bug Fixes

* bump go 1.25.12 ([#293](https://github.com/Tim275/drova/issues/293)) ([1f4a7f3](https://github.com/Tim275/drova/commit/1f4a7f3e92f7c409f54adf32d4fe68878299f28e))

## [0.22.11](https://github.com/Tim275/drova/compare/v0.22.10...v0.22.11) (2026-07-15)


### Bug Fixes

* **deps:** update golang:1.26-alpine docker digest to 111d791 ([#217](https://github.com/Tim275/drova/issues/217)) ([67e54de](https://github.com/Tim275/drova/commit/67e54de0c4b97d31c26672b78ca0172ef1829eed))
* **deps:** update module golang.org/x/crypto to v0.53.0 ([#270](https://github.com/Tim275/drova/issues/270)) ([61f1baa](https://github.com/Tim275/drova/commit/61f1baa7cdd10583f61dd56f751e64c677c1011d))

## [0.22.10](https://github.com/Tim275/drova/compare/v0.22.9...v0.22.10) (2026-07-03)


### Bug Fixes

* authz hardening ([#281](https://github.com/Tim275/drova/issues/281)) ([b530b4e](https://github.com/Tim275/drova/commit/b530b4e899a46f94efda5e2eb1b6abee03bfe749))
* backend idempotency ([#282](https://github.com/Tim275/drova/issues/282)) ([62ee710](https://github.com/Tim275/drova/commit/62ee7109c6a9bcc6b6a7c077007ab507776a8a2d))
* consistent trip-event guards ([#279](https://github.com/Tim275/drova/issues/279)) ([7bb0f10](https://github.com/Tim275/drova/commit/7bb0f10f6ebba93e2bac3b42002b839a73b44aa6))

## [0.22.9](https://github.com/Tim275/drova/compare/v0.22.8...v0.22.9) (2026-07-02)


### Bug Fixes

* rider cancel bolt style ([#277](https://github.com/Tim275/drova/issues/277)) ([7ae25db](https://github.com/Tim275/drova/commit/7ae25db2ccfd76ae648bee31f077f3a60b9499c4))

## [0.22.8](https://github.com/Tim275/drova/compare/v0.22.7...v0.22.8) (2026-07-02)


### Bug Fixes

* logout instant view switch ([#275](https://github.com/Tim275/drova/issues/275)) ([968396e](https://github.com/Tim275/drova/commit/968396ecdc67c37889c9b6d5a13dd9f871d41ee3))

## [0.22.7](https://github.com/Tim275/drova/compare/v0.22.6...v0.22.7) (2026-07-02)


### Bug Fixes

* driver presence heartbeat ([#273](https://github.com/Tim275/drova/issues/273)) ([9aff1a4](https://github.com/Tim275/drova/commit/9aff1a41d9bfbc18be98df5042d9ba5a9c88bedf))

## [0.22.6](https://github.com/Tim275/drova/compare/v0.22.5...v0.22.6) (2026-07-01)


### Bug Fixes

* **deps:** update nginxinc/nginx-unprivileged:stable-alpine3.23 docker digest to fd3314e ([#264](https://github.com/Tim275/drova/issues/264)) ([b1b69ae](https://github.com/Tim275/drova/commit/b1b69ae26a55b84b642e975c1b7a5c04ecbc2863))

## [0.22.5](https://github.com/Tim275/drova/compare/v0.22.4...v0.22.5) (2026-07-01)


### Bug Fixes

* bump x/net + x/crypto for CVEs ([#268](https://github.com/Tim275/drova/issues/268)) ([e441c10](https://github.com/Tim275/drova/commit/e441c105d6f382bf652b43fc63fbcadf67711023))

## [0.22.4](https://github.com/Tim275/drova/compare/v0.22.3...v0.22.4) (2026-06-17)


### Bug Fixes

* **deps:** update nginxinc/nginx-unprivileged:stable-alpine3.23 docker digest to de3e40e ([#243](https://github.com/Tim275/drova/issues/243)) ([090010c](https://github.com/Tim275/drova/commit/090010cce33dc293e08d11794a759a4c89f2b0c1))

## [0.22.3](https://github.com/Tim275/drova/compare/v0.22.2...v0.22.3) (2026-06-17)


### Bug Fixes

* sanitize log input ([#251](https://github.com/Tim275/drova/issues/251)) ([ea5a1c5](https://github.com/Tim275/drova/commit/ea5a1c599ff68d9f70f748d2c2733cb914d5ecf4))

## [0.22.2](https://github.com/Tim275/drova/compare/v0.22.1...v0.22.2) (2026-06-17)


### Bug Fixes

* logging consistency ([#254](https://github.com/Tim275/drova/issues/254)) ([5e19a61](https://github.com/Tim275/drova/commit/5e19a619fe582b58d999b8d14bb4a87353b131da))

## [0.22.1](https://github.com/Tim275/drova/compare/v0.22.0...v0.22.1) (2026-06-16)


### Bug Fixes

* tolerate gha cache flake ([#244](https://github.com/Tim275/drova/issues/244)) ([742ece3](https://github.com/Tim275/drova/commit/742ece33e3d08911933c2204a989f358686bc9e3))

## [0.22.0](https://github.com/Tim275/drova/compare/v0.21.0...v0.22.0) (2026-06-16)


### Features

* driver earnings view ([#247](https://github.com/Tim275/drova/issues/247)) ([25113d6](https://github.com/Tim275/drova/commit/25113d64ba7f65a9f0d681438dc98636ba0e444e))
* manual trip flow ([#245](https://github.com/Tim275/drova/issues/245)) ([d12fac5](https://github.com/Tim275/drova/commit/d12fac5784573a51e2b79d7d2921bdccf0559fbd))

## [0.21.0](https://github.com/Tim275/drova/compare/v0.20.0...v0.21.0) (2026-06-14)


### Features

* instrument chat http ([#239](https://github.com/Tim275/drova/issues/239)) ([2908e54](https://github.com/Tim275/drova/commit/2908e549d0463e15fc094336116c5f6e59d241a6))

## [0.20.0](https://github.com/Tim275/drova/compare/v0.19.5...v0.20.0) (2026-06-13)


### Features

* kafka metrics ([#238](https://github.com/Tim275/drova/issues/238)) ([a86ba31](https://github.com/Tim275/drova/commit/a86ba311078a0e087b55b516a105077e1c53d9fe))


### Bug Fixes

* rotate seed creds + frontend e2e + rollback race ([#236](https://github.com/Tim275/drova/issues/236)) ([ec48fbd](https://github.com/Tim275/drova/commit/ec48fbd6943ffe70d3e57939ee8cb2be1605dd24))

## [0.19.5](https://github.com/Tim275/drova/compare/v0.19.4...v0.19.5) (2026-06-10)


### Bug Fixes

* pipeline gates + e2e coverage ([#233](https://github.com/Tim275/drova/issues/233)) ([c094c08](https://github.com/Tim275/drova/commit/c094c089c0a5e7586c51bca35c34a0fcdd660a20))

## [0.19.4](https://github.com/Tim275/drova/compare/v0.19.3...v0.19.4) (2026-06-10)


### Bug Fixes

* token refresh, ws backoff, sim race, dead code ([#231](https://github.com/Tim275/drova/issues/231)) ([99f8604](https://github.com/Tim275/drova/commit/99f86040bbbaca44343ac847629a14247980a4e5))

## [0.19.3](https://github.com/Tim275/drova/compare/v0.19.2...v0.19.3) (2026-06-10)


### Performance Improvements

* cold-start hardening (automaxprocs + readyz + grpc health) ([#228](https://github.com/Tim275/drova/issues/228)) ([2859169](https://github.com/Tim275/drova/commit/285916966fd082be88b3b34cf52e5fbe3ac923ce))

## [0.19.2](https://github.com/Tim275/drova/compare/v0.19.1...v0.19.2) (2026-06-09)


### Bug Fixes

* trigger release for login background ([d2ab281](https://github.com/Tim275/drova/commit/d2ab2818a83c3b270c898461c289b20d9360fb9b))

## [0.19.1](https://github.com/Tim275/drova/compare/v0.19.0...v0.19.1) (2026-06-09)


### Bug Fixes

* trigger release for frontend logout fixes ([906f743](https://github.com/Tim275/drova/commit/906f7439ef16f2ae2abc7b7d1fbb9ce9151b783e))

## [0.19.0](https://github.com/Tim275/drova/compare/v0.18.16...v0.19.0) (2026-06-09)


### Features

* driver presence + outbox + ES read-model + sim ([#221](https://github.com/Tim275/drova/issues/221)) ([78cb408](https://github.com/Tim275/drova/commit/78cb408590944ee3acc74ad3aef40f210e96918f))


### Bug Fixes

* **deps:** update nginxinc/nginx-unprivileged:stable-alpine3.23 docker digest to 0a1e718 ([#214](https://github.com/Tim275/drova/issues/214)) ([126b887](https://github.com/Tim275/drova/commit/126b887c9d005cb16fbc03b34c71139bd421c07e))
* **deps:** update nginxinc/nginx-unprivileged:stable-alpine3.23 docker digest to 37f356a ([#222](https://github.com/Tim275/drova/issues/222)) ([f304ce7](https://github.com/Tim275/drova/commit/f304ce77571444f37411525f6ea7d1c62daf1d14))

## [0.18.16](https://github.com/Tim275/drova/compare/v0.18.15...v0.18.16) (2026-05-25)


### Bug Fixes

* **deps:** update nginxinc/nginx-unprivileged:stable-alpine3.23 docker digest to df0e9ed ([#194](https://github.com/Tim275/drova/issues/194)) ([35544af](https://github.com/Tim275/drova/commit/35544af28c803dfccf36f3d23cc365d2701a3879))
* redis reconnect + mapbox status check ([#212](https://github.com/Tim275/drova/issues/212)) ([ba84937](https://github.com/Tim275/drova/commit/ba849377a9933a1d483bc019635f93b180795fe4))

## [0.18.15](https://github.com/Tim275/drova/compare/v0.18.14...v0.18.15) (2026-05-18)


### Bug Fixes

* ws/ticket nginx route comment ([#206](https://github.com/Tim275/drova/issues/206)) ([698e4a7](https://github.com/Tim275/drova/commit/698e4a71c89736b41d24135cc46da10960af3551))

## [0.18.14](https://github.com/Tim275/drova/compare/v0.18.13...v0.18.14) (2026-05-18)


### Bug Fixes

* reset dsOffline/dsOnline on WS auth failure ([#203](https://github.com/Tim275/drova/issues/203)) ([0f2a758](https://github.com/Tim275/drova/commit/0f2a75824bc8a2865897658a0ce1c61b61a00350))

## [0.18.13](https://github.com/Tim275/drova/compare/v0.18.12...v0.18.13) (2026-05-18)


### Bug Fixes

* nginx no-cache headers for index.html ([#200](https://github.com/Tim275/drova/issues/200)) ([37a0871](https://github.com/Tim275/drova/commit/37a087150d51d7b384efe0b17803b9d4d6e448e2))

## [0.18.12](https://github.com/Tim275/drova/compare/v0.18.11...v0.18.12) (2026-05-18)


### Bug Fixes

* driver ws auth state reset on reconnect ([#197](https://github.com/Tim275/drova/issues/197)) ([ded14ff](https://github.com/Tim275/drova/commit/ded14ff03634ee62bb12a266f7fe88bb3be1d184))

## [0.18.11](https://github.com/Tim275/drova/compare/v0.18.10...v0.18.11) (2026-05-18)


### Bug Fixes

* opentelemetry logging pipeline ([#195](https://github.com/Tim275/drova/issues/195)) ([47c0ad8](https://github.com/Tim275/drova/commit/47c0ad87b73ece550ddcdbb2c7ddc42da7570057))

## [0.18.10](https://github.com/Tim275/drova/compare/v0.18.9...v0.18.10) (2026-05-17)


### Bug Fixes

* Go adjustments ([#191](https://github.com/Tim275/drova/issues/191)) ([56983ac](https://github.com/Tim275/drova/commit/56983ac6b3575f02f2ca7c8c877b802f4b78ace5))

## [0.18.9](https://github.com/Tim275/drova/compare/v0.18.8...v0.18.9) (2026-05-16)


### Bug Fixes

* chat and some hardening ([#189](https://github.com/Tim275/drova/issues/189)) ([3f92449](https://github.com/Tim275/drova/commit/3f92449d0911e2ff497cbb969108b7e47952cc73))

## [0.18.8](https://github.com/Tim275/drova/compare/v0.18.7...v0.18.8) (2026-05-16)


### Bug Fixes

* WS subscriber reconnect + route cache + driver is_active ([2bee124](https://github.com/Tim275/drova/commit/2bee12484cf6ba2551cb50d57fbf7ac6fcd05c6a))

## [0.18.7](https://github.com/Tim275/drova/compare/v0.18.6...v0.18.7) (2026-05-15)


### Bug Fixes

* jsonb cast for ride fare route field ([21b1b20](https://github.com/Tim275/drova/commit/21b1b208d3f0ec6c19bb9a69e4324a194e7c11c6))

## [0.18.6](https://github.com/Tim275/drova/compare/v0.18.5...v0.18.6) (2026-05-15)


### Bug Fixes

* kafka consumer backoff ([276d49c](https://github.com/Tim275/drova/commit/276d49c78a743e6a73e32642a9e758dbc8ce802e))

## [0.18.5](https://github.com/Tim275/drova/compare/v0.18.4...v0.18.5) (2026-05-15)


### Bug Fixes

* remove broken app-layer rate limit ([#100](https://github.com/Tim275/drova/issues/100)) ([1896e37](https://github.com/Tim275/drova/commit/1896e37efcd1c5050333ca8d9150ea411abb26bb))

## [0.18.4](https://github.com/Tim275/drova/compare/v0.18.3...v0.18.4) (2026-05-14)


### Bug Fixes

* yq v4.53.2 + sha256 ([80ca41b](https://github.com/Tim275/drova/commit/80ca41be2498299e6b16b1923f3bed2eada30084))

## [0.18.3](https://github.com/Tim275/drova/compare/v0.18.2...v0.18.3) (2026-05-14)


### Bug Fixes

* rebuild wenn image fehlt ([23a9220](https://github.com/Tim275/drova/commit/23a9220fb035c64625baed70e14a43df943ecda6))

## [0.18.2](https://github.com/Tim275/drova/compare/v0.18.1...v0.18.2) (2026-05-14)


### Bug Fixes

* crane checksums.txt statt sha256 ([f611181](https://github.com/Tim275/drova/commit/f6111814951dcfc2d6b32f9fdbf88d3e9bd31f7c))

## [0.18.1](https://github.com/Tim275/drova/compare/v0.18.0...v0.18.1) (2026-05-14)


### Bug Fixes

* crane sha check + cosign v4 ([2985bef](https://github.com/Tim275/drova/commit/2985befedfddfd9ce2873235ea366d63daf9b2ff))

## [0.18.0](https://github.com/Tim275/drova/compare/v0.17.1...v0.18.0) (2026-05-14)


### Features

* crane to prevent building images... ([#84](https://github.com/Tim275/drova/issues/84)) ([d8d7edb](https://github.com/Tim275/drova/commit/d8d7edb4e6e7d0471579810e6c5094463871a9fe))


### Bug Fixes

* **deps:** update module github.com/segmentio/kafka-go to v0.4.51 ([#83](https://github.com/Tim275/drova/issues/83)) ([da2b3de](https://github.com/Tim275/drova/commit/da2b3deeb205add7a7446b33a63af89e454f331e))
* **renovate:** use real renovate[bot] commit-author email ([17f8294](https://github.com/Tim275/drova/commit/17f8294d1dd94af23fd24ebf9e2bbbadde2d90c4))

## [0.17.1](https://github.com/Tim275/drova/compare/v0.17.0...v0.17.1) (2026-05-14)


### Bug Fixes

* **renovate:** add gitIgnoredAuthors to unblock v43 abort ([#79](https://github.com/Tim275/drova/issues/79)) ([45056c8](https://github.com/Tim275/drova/commit/45056c883132b99b301e069fcba2af08285d1a24))
* **renovate:** add real commit-author email to gitIgnoredAuthors ([ba8ecbd](https://github.com/Tim275/drova/commit/ba8ecbd8f2aff47be9711d5f28557803db375107))

## [0.17.0](https://github.com/Tim275/drova/compare/v0.16.2...v0.17.0) (2026-05-13)


### Features

* use POOL_URL + SimpleProtocol for PgBouncer ([#76](https://github.com/Tim275/drova/issues/76)) ([b3e3904](https://github.com/Tim275/drova/commit/b3e39042787aac4c5518618500081d57da4a590f))

## [0.16.2](https://github.com/Tim275/drova/compare/v0.16.1...v0.16.2) (2026-05-12)


### Bug Fixes

* strip CRLF from email recipient to prevent header injection ([58aa9a2](https://github.com/Tim275/drova/commit/58aa9a29017c33c093973634cc587cf282fdb633))

## [0.16.1](https://github.com/Tim275/drova/compare/v0.16.0...v0.16.1) (2026-05-12)


### Bug Fixes

* complete e2e-overlay for k3d CI ([06bc5ac](https://github.com/Tim275/drova/commit/06bc5ac1fc9468b8186e017ddf16794a809eb44d))
* declare GITOPS_PAT secret in e2e-tests workflow_call ([2692226](https://github.com/Tim275/drova/commit/269222635fde516e10437aff3cba4f1576234f0c))
* workflow_dispatch tag handling ([d5e6aa7](https://github.com/Tim275/drova/commit/d5e6aa72ee9696501f3803a45b9ce4d0ce7ee325))
* workflow-level permissions for reusable workflow ([cced5d9](https://github.com/Tim275/drova/commit/cced5d967122836ce5c91db743e86ba2f3eb4fa1))

## [0.16.0](https://github.com/Tim275/drova/compare/v0.15.0...v0.16.0) (2026-05-11)


### Features

* driver reconnect, refresh token, tests, pipeline hardening ([679eee9](https://github.com/Tim275/drova/commit/679eee97ff337dad08917164ad06ce333188e57a))

## [0.15.0](https://github.com/Tim275/drova/compare/v0.14.0...v0.15.0) (2026-05-04)


### Features

* ADJUST frontend setting ([74849e3](https://github.com/Tim275/drova/commit/74849e340b24670f1376cd127863dae68f5d1a84))
* Redis GEOSEARCH + 12-Factor fixes ([5cbcbbc](https://github.com/Tim275/drova/commit/5cbcbbc1696de2724d74b8b1e2bb3e7b3de7c23b))


### Bug Fixes

* checkout main branch to avoid detached HEAD ([cdac389](https://github.com/Tim275/drova/commit/cdac38994704baca0956d8c714d7160baef8613f))
* frontend error ([1763e09](https://github.com/Tim275/drova/commit/1763e09c0826c7ef73b1abb7e2acbab2aeb24518))
* phone validation + map extrapolation + activation redirect ([e2d4602](https://github.com/Tim275/drova/commit/e2d46020f0e36a3be62fe05f07f4479b70379150))
* restore working pipeline config ([5e86d52](https://github.com/Tim275/drova/commit/5e86d52293a8cb0a9221713029c0cdd3400674d6))
* test password uppercase ([94d12b1](https://github.com/Tim275/drova/commit/94d12b1e86e041dd595bba724dfb652d11550bb6))
* tidy exit code capture ([14fd40d](https://github.com/Tim275/drova/commit/14fd40d6d4669035d4c51e4a6c7229d7a00259b0))
* trivy non-blocking, decouple deploy from scan ([c4a89c8](https://github.com/Tim275/drova/commit/c4a89c89f907e9e265a5746d2e37871289705dfe))

## [0.12.0](https://github.com/Tim275/drova/compare/v0.11.2...v0.12.0) (2026-05-04)


### Features

* ADJUST frontend setting ([74849e3](https://github.com/Tim275/drova/commit/74849e340b24670f1376cd127863dae68f5d1a84))
* Redis GEOSEARCH + 12-Factor fixes ([5cbcbbc](https://github.com/Tim275/drova/commit/5cbcbbc1696de2724d74b8b1e2bb3e7b3de7c23b))


### Bug Fixes

* checkout main branch to avoid detached HEAD ([cdac389](https://github.com/Tim275/drova/commit/cdac38994704baca0956d8c714d7160baef8613f))
* frontend error ([1763e09](https://github.com/Tim275/drova/commit/1763e09c0826c7ef73b1abb7e2acbab2aeb24518))
* phone validation + map extrapolation + activation redirect ([e2d4602](https://github.com/Tim275/drova/commit/e2d46020f0e36a3be62fe05f07f4479b70379150))
* restore working pipeline config ([5e86d52](https://github.com/Tim275/drova/commit/5e86d52293a8cb0a9221713029c0cdd3400674d6))
* test password uppercase ([94d12b1](https://github.com/Tim275/drova/commit/94d12b1e86e041dd595bba724dfb652d11550bb6))
* tidy exit code capture ([14fd40d](https://github.com/Tim275/drova/commit/14fd40d6d4669035d4c51e4a6c7229d7a00259b0))
* trivy non-blocking, decouple deploy from scan ([c4a89c8](https://github.com/Tim275/drova/commit/c4a89c89f907e9e265a5746d2e37871289705dfe))

## [0.11.2](https://github.com/Tim275/drova/compare/v0.11.1...v0.11.2) (2026-05-01)


### Bug Fixes

* add trip→user gRPC arrow in diagram ([b8ee9f3](https://github.com/Tim275/drova/commit/b8ee9f373592356008f662c9f4b4137cdd64e449))
* driver geo + rider history ([9d12e56](https://github.com/Tim275/drova/commit/9d12e56005b196a2c81d10ffa6211d60d9c314e2))
* readme cleanup ([a7503e4](https://github.com/Tim275/drova/commit/a7503e41dfba1acfd76ce55b99eab064708c2c62))

## [0.11.1](https://github.com/Tim275/drova/compare/v0.11.0...v0.11.1) (2026-05-01)


### Bug Fixes

* driver geo + rider history ([9d12e56](https://github.com/Tim275/drova/commit/9d12e56005b196a2c81d10ffa6211d60d9c314e2))
* password regex + kafka TLS support ([b0bb30b](https://github.com/Tim275/drova/commit/b0bb30b1ee1175350aae31c4963fdf7e30fac55d))

## [0.11.0](https://github.com/Tim275/drova/compare/v0.10.0...v0.11.0) (2026-05-01)


### Features

* Redis GEOSEARCH + 12-Factor fixes ([4f8f677](https://github.com/Tim275/drova/commit/4f8f6777f6fa755b5d47e4d0808b970482fb7c21))
* SASL SCRAM-512, CSP fix, autocomplete, lerp animation, validation ([6af931b](https://github.com/Tim275/drova/commit/6af931b308a4ec115d1ce665aaabccc1bbea0860))


### Bug Fixes

* driver geo + rider history ([9d12e56](https://github.com/Tim275/drova/commit/9d12e56005b196a2c81d10ffa6211d60d9c314e2))
* password regex + kafka TLS support ([b0bb30b](https://github.com/Tim275/drova/commit/b0bb30b1ee1175350aae31c4963fdf7e30fac55d))
* phone validation + map extrapolation + activation redirect ([3c15e99](https://github.com/Tim275/drova/commit/3c15e99653fef5b71abd7fcd54b3a715660b430d))

## [0.10.0](https://github.com/Tim275/drova/compare/v0.9.9...v0.10.0) (2026-04-30)


### Features

* Kafka 3-broker KRaft cluster (RF=3) ([afa630f](https://github.com/Tim275/drova/commit/afa630fc0abf9e3b24d9c5e995197cb077e1d477))
* Kafka 3-broker KRaft cluster (RF=3) ([afa630f](https://github.com/Tim275/drova/commit/afa630fc0abf9e3b24d9c5e995197cb077e1d477))
* otel log bridge in shared logger + gRPC user-service migration ([54dc0d3](https://github.com/Tim275/drova/commit/54dc0d3914ffac0b570f79b37c4ee5c912cd12ac))
* otel logger bridge ([5f8ecac](https://github.com/Tim275/drova/commit/5f8ecac172fbd7d5972736b45c9bcb2669c2d008))
* user-service gRPC migration ([bb44afd](https://github.com/Tim275/drova/commit/bb44afde6ee88e288e49ecdc82c6bb0d29ec5900))
* user-service gRPC migration ([bb44afd](https://github.com/Tim275/drova/commit/bb44afde6ee88e288e49ecdc82c6bb0d29ec5900))


### Bug Fixes

* circuit breaker + ci lint version ([db3e86f](https://github.com/Tim275/drova/commit/db3e86f8b7a967094659b4926308debacf9cfebe))
* login supports Basic Auth + JSON body ([2033234](https://github.com/Tim275/drova/commit/20332342a3f366fcaad1c68cd87cfa7ae9c9d427))

## [0.9.1](https://github.com/Tim275/drova/compare/v0.9.0...v0.9.1) (2026-04-29)


### Bug Fixes

* path filters on trigger, remove broken trivy ([eaefe8b](https://github.com/Tim275/drova/commit/eaefe8b1c026920d6a9a89b1a1faad36acb68139))
* trivy action version ([e4f33fb](https://github.com/Tim275/drova/commit/e4f33fb4916dfe2335e16b5d596233bf7b48567c))
* use net.JoinHostPort for IPv6 compat ([2a3089c](https://github.com/Tim275/drova/commit/2a3089cd9a92de5563488ec11d0174403d1e7430))
