# Change Log

All notable changes to this project will be documented in this file.
See [Conventional Commits](https://conventionalcommits.org) for commit guidelines.

# [0.15.0](https://github.com/serenis-health/mysql-queue/compare/0.13.0...0.15.0) (2026-12-10)

### Features

* **core:** accept mysql2 connection options as an alternative to dbUri ([8efa697](https://github.com/serenis-health/mysql-queue/commit/8efa697f2c3f5d5d24dabb17b986b872faeecd56))
* **core:** expose interal pool options ([#102](https://github.com/serenis-health/mysql-queue/issues/102)) ([ccc1f43](https://github.com/serenis-health/mysql-queue/commit/ccc1f437d1ed42a394ea6939dda2b4aaa53adaa3))
* **worker:** expose onJobProcessed with the outcome of each attempt ([#105](https://github.com/serenis-health/mysql-queue/issues/105)) ([222aba7](https://github.com/serenis-health/mysql-queue/commit/222aba730246830a11297ef526d3fec0636cdb24))

# [0.14.0](https://github.com/serenis-health/mysql-queue/compare/0.13.0...0.14.0) (2026-12-10)

### Features

* **core:** expose interal pool options ([#102](https://github.com/serenis-health/mysql-queue/issues/102)) ([ccc1f43](https://github.com/serenis-health/mysql-queue/commit/ccc1f437d1ed42a394ea6939dda2b4aaa53adaa3))
* **worker:** expose onJobProcessed with the outcome of each attempt ([#105](https://github.com/serenis-health/mysql-queue/issues/105)) ([222aba7](https://github.com/serenis-health/mysql-queue/commit/222aba730246830a11297ef526d3fec0636cdb24))

# [0.13.0](https://github.com/serenis-health/mysql-queue/compare/0.12.1...0.13.0) (2026-06-05)

### Bug Fixes

* **ui:** periodic jobs last run ([dc0dbcf](https://github.com/serenis-health/mysql-queue/commit/dc0dbcf849661f3b45a4969e480027e70a011b18))

### Features

* **cleanup:** add duration logs ([78c5a1b](https://github.com/serenis-health/mysql-queue/commit/78c5a1b2ee7aad9beb9b145cbcced4d4c38f4b34))
* **worker:** include job name in onJobFailed hook ([97f5087](https://github.com/serenis-health/mysql-queue/commit/97f5087b1861eb6dc02e900a5aaae2ea0af765ec))

### Performance Improvements

* **cleanup:** remove ORDER BY to eliminate per-batch filesort ([969daf7](https://github.com/serenis-health/mysql-queue/commit/969daf7b1ec30d540e1cbbcc3974a6ba32bf2fe8))

## [0.12.1](https://github.com/serenis-health/mysql-queue/compare/0.12.0...0.12.1) (2026-04-17)

### Performance Improvements

* **core:** better polling index ([01afd8b](https://github.com/serenis-health/mysql-queue/commit/01afd8bbb64e4aaa2b79c59022c223430133703b))
* **core:** check for paused queue one time every 5min ([4897cb4](https://github.com/serenis-health/mysql-queue/commit/4897cb4d2d83f5fda02b2bfd80b678eccfaf7ee1))

# [0.12.0](https://github.com/serenis-health/mysql-queue/compare/0.11.1...0.12.0) (2026-04-07)

### Features

* **worker:** support onJobClaimed hook ([#90](https://github.com/serenis-health/mysql-queue/issues/90)) ([a3ea652](https://github.com/serenis-health/mysql-queue/commit/a3ea652ce998fb3abbbffb7a0e39ec4b16ee4c31))

## [0.11.1](https://github.com/serenis-health/mysql-queue/compare/0.11.0...0.11.1) (2026-04-07)

### Bug Fixes

* **core:** safe setTimeout chunking for cron delays beyond 24.8 days ([06a65e3](https://github.com/serenis-health/mysql-queue/commit/06a65e3b5bab4975c91f0363373d3a4d6da98671))

# [0.11.0](https://github.com/serenis-health/mysql-queue/compare/0.10.0...0.11.0) (2026-03-26)

### Features

* **core:** use cron scheduler for cleanup ([305a3ef](https://github.com/serenis-health/mysql-queue/commit/305a3ef26c357330f0c4ef39c7ae47044b9f163f))

# [0.10.0](https://github.com/serenis-health/mysql-queue/compare/0.9.0...0.10.0) (2026-03-25)

### Features

* **cleanup:** add automatic cleanup of old completed jobs with per-queue retention ([6434359](https://github.com/serenis-health/mysql-queue/commit/6434359219efbefd8880ef25c88afca76d0babbb))
* **core:** avoid unnecessary sleep between polling cycles when jobs are found ([ed4eade](https://github.com/serenis-health/mysql-queue/commit/ed4eade146a71cce7dde0807424904fb6a0387ba))

# [0.9.0](https://github.com/serenis-health/mysql-queue/compare/0.8.1...0.9.0) (2025-12-05)

### Features

* **core:** extend pending dedup key also to running state ([f7e4795](https://github.com/serenis-health/mysql-queue/commit/f7e47955c6a0336e13880a6f651d5898d255703a))

## [0.8.1](https://github.com/serenis-health/mysql-queue/compare/0.8.0...0.8.1) (2025-11-02)

### Bug Fixes

* **core:** enqueue generic ([c71ca94](https://github.com/serenis-health/mysql-queue/commit/c71ca94cafaa2f332773048d436a62c5e40fc059))

# [0.8.0](https://github.com/serenis-health/mysql-queue/compare/0.7.0...0.8.0) (2025-11-02)

### Bug Fixes

* **ui:** skip env validation during build ([71cfc52](https://github.com/serenis-health/mysql-queue/commit/71cfc5213929bccfd76563d2dfd6c2ef1ecc7a4b))

### Features

* **core:** add ability to include periodic schedule time in payload ([dfa39d8](https://github.com/serenis-health/mysql-queue/commit/dfa39d810ad28ec46344a6ea4cdfa009c0f8c389))
* **core:** add periodic jobs scheduler and simple leader election ([3cde71f](https://github.com/serenis-health/mysql-queue/commit/3cde71f78d876a2d96bf25726204ee68de35a881))
* **core:** introduce concurrent job processing ([7fcbf85](https://github.com/serenis-health/mysql-queue/commit/7fcbf85f591225e093123bebb4a26a888fa033b8))
* **ui:** introduce custom signup error page ([7c1700e](https://github.com/serenis-health/mysql-queue/commit/7c1700eaf2b54c06c29dba47ab10d0706347e0e1))
* **ui:** introduce dashboard and new tables ([0702154](https://github.com/serenis-health/mysql-queue/commit/070215481a0aad185230cf10533579356b934fec))

# [0.7.0](https://github.com/serenis-health/mysql-queue/compare/0.6.1...0.7.0) (2025-10-16)

### Features

* **core:** change worker model from atomic completion to independent job processing ([46194a6](https://github.com/serenis-health/mysql-queue/commit/46194a6dbfc6b3fe7d241eb181b0dd6fcc4d59a0))

## [0.6.1](https://github.com/serenis-health/mysql-queue/compare/0.6.0...0.6.1) (2025-10-06)

### Bug Fixes

* **core:** upsert queue must not reset queue paused flag ([2f589b1](https://github.com/serenis-health/mysql-queue/commit/2f589b1fa56c1e02276495e88d851173096f32f2))
* **core:** wrong pending dedup key index ([a2578ba](https://github.com/serenis-health/mysql-queue/commit/a2578ba1e3e179fb9f6dfe2045c07383eec11c84))

# [0.6.0](https://github.com/serenis-health/mysql-queue/compare/0.5.1...0.6.0) (2025-10-02)

### Features

* **core:** pause queue ([6e5da97](https://github.com/serenis-health/mysql-queue/commit/6e5da9763567ed85c7b576ee995dd87700bc47b6))

## [0.5.1](https://github.com/serenis-health/mysql-queue/compare/0.5.0...0.5.1) (2025-10-01)

### Bug Fixes

* **core:** session execute use mysql connection query method ([b571cba](https://github.com/serenis-health/mysql-queue/commit/b571cba0877876955fb935fc0eb8d667eff66b5c))

# [0.5.0](https://github.com/serenis-health/mysql-queue/compare/0.3.0...0.5.0) (2025-10-01)

### Bug Fixes

* **core:** session methods returns ([7f7c903](https://github.com/serenis-health/mysql-queue/commit/7f7c90332d59b01d5c7f923b56df031b08a5eafd))

### Features

* **core:** add idempotence and pending deduplication ([d8635e8](https://github.com/serenis-health/mysql-queue/commit/d8635e8c5abcb2302acca41feffd4583fd4fa74e))

# [0.4.0](https://github.com/serenis-health/mysql-queue/compare/0.3.0...0.4.0) (2025-09-28)

### Features

* **core:** add idempotence and pending deduplication ([d8635e8](https://github.com/serenis-health/mysql-queue/commit/d8635e8c5abcb2302acca41feffd4583fd4fa74e))

# 0.3.0 (2025-09-28)

### Features

* **core:** improve session for insert or update queries ([6837ae6](https://github.com/serenis-health/mysql-queue/commit/6837ae65319dc4ee11415e9be07abe2ae8551cc0))

# 0.2.0 (2025-09-15)

### Bug Fixes

* **core:** align get enqueue raw sql behavior with enqueue with empty array param ([7f1ede0](https://github.com/serenis-health/mysql-queue/commit/7f1ede095fa0908877f6a5217350d990614016c3))
* **core:** correct typos ([a921857](https://github.com/serenis-health/mysql-queue/commit/a921857980779701a302821067b0285abc926ee0))
* **core:** db use utc dates ([31170dd](https://github.com/serenis-health/mysql-queue/commit/31170dd693258f28a389b01b49ee99c4529496ff))
* **core:** enqueue throws if queue does not exists ([97eb1b0](https://github.com/serenis-health/mysql-queue/commit/97eb1b020c0238c9e3ab22be5afe57b497c40946))
* **core:** non blocking callback abort due worker abort ([0f4e238](https://github.com/serenis-health/mysql-queue/commit/0f4e238babb7e87a45876e06e3500eac7b635395))
* remove db query from job failed callback ([#41](https://github.com/serenis-health/mysql-queue/issues/41)) ([6349c6f](https://github.com/serenis-health/mysql-queue/commit/6349c6f168c9f51dbe45437c194a276262793cb3))

### Features

* add on job failed callback ([db15e04](https://github.com/serenis-health/mysql-queue/commit/db15e0450bbea879cd1bfedd1746df4187fe4410))
* **core:** add partition concept ([738a67f](https://github.com/serenis-health/mysql-queue/commit/738a67fa0fcff99106b575db2bd06c3f12ada86b))
* **core:** add payload max size check ([5adce5c](https://github.com/serenis-health/mysql-queue/commit/5adce5c4e2b649436c4ef42ee6954cc14a4d702d))
* **core:** add tablesPrefix option ([0785962](https://github.com/serenis-health/mysql-queue/commit/0785962e746001c57e5a1567bdaf6f617faaa0d3))
* **core:** better indexes and mysql locks usage ([db78927](https://github.com/serenis-health/mysql-queue/commit/db78927a2685680a05fcc66b95f6ebdadd602741))
* **core:** get job execution promise with count ([51f3f31](https://github.com/serenis-health/mysql-queue/commit/51f3f31fa09734dcc86e410d625d25976ba57462))
* **core:** get promise for job execution ([8a93f6e](https://github.com/serenis-health/mysql-queue/commit/8a93f6ef1b05ef2c21f78e1030636aeca94d036a))
* **core:** handle lock during initial migrations ([f69fe7d](https://github.com/serenis-health/mysql-queue/commit/f69fe7dec90ccd30efab21adce29d4aa5d69cd40))
* **core:** replace connection with external db on enqueue method ([f768f1e](https://github.com/serenis-health/mysql-queue/commit/f768f1e04a0a04662463e94905b833faac99e1ca))
* **core:** truncate latestFailureReason ([f3a4e1c](https://github.com/serenis-health/mysql-queue/commit/f3a4e1c749f4fad6d0a75cac5fd67dbb6f11d8fd))
* **ui:** first version ([06fd5da](https://github.com/serenis-health/mysql-queue/commit/06fd5daf30f810c751a90ac0650b0cc1b2c3a91a))
