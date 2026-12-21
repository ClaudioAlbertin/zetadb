# Hosting for remote benchmarks

2026-12-21. Where to run the multi-node benchmarks (three database nodes
and a load generator) so that nothing is paid between runs.

## Needs [analysis]

- **Pay only while running.** Servers are created for a session and
  deleted after it; stopped servers still bill on the providers below.
- **Dedicated vCPUs.** Shared vCPUs let a neighbour's load into p99 and
  p99.9, which are what R-PERF-1 compares.
- **Local NVMe with fast fsync.** Every write with `--ack disk` waits for
  an fsync; network block storage (EBS, Hetzner Volumes) adds about a
  millisecond **[unverified]** and would measure the storage service.
  Datacenter drives with power-loss protection make fsync tens of
  microseconds **[unverified]**; check with `fio --fsync=1` before
  trusting a provider.
- **An API**, so a script creates and deletes the whole cluster.

## Providers

**Hetzner Cloud.**
- Billing rounds up to whole hours, with a monthly cap; a server bills
  until deleted, on or off; Primary IPv4 bills separately, even when
  unassigned ([billing FAQ](https://docs.hetzner.com/cloud/billing/faq/)).
- Prices rose on 15 June 2026; dedicated-vCPU (CCX) servers by about
  2.1–2.7×, for example CCX13 from €15.99 to €42.99 a month
  ([Northflank](https://northflank.com/blog/hetzner-cloud-server-price-increases);
  secondary source, check the console).
- Dedicated vCPUs in the CCX line. Local storage is NVMe
  ([technical FAQ](https://docs.hetzner.com/cloud/technical-details/faq)),
  reportedly in a RAID10 on the host shared by its VMs
  ([Better Stack review](https://betterstack.com/community/guides/web-servers/hetzner-cloud-review/));
  nothing says a VM's disk share is isolated from its neighbours'.
- A spread placement group puts up to 10 servers on different physical
  hosts, free ([placement groups](https://docs.hetzner.com/cloud/placement-groups/overview/)).

**Better Stack Cloud.** Launched on 1 December 2026
([announcement](https://betterstack.com/blog/betterstack-launches-cloud/)).
- Billed per started hour up to a monthly cap
  ([pricing docs](https://betterstack.com/docs/cloud/pricing/); the
  started-hour and stopped-server rules came from a summary of the page,
  not its text).
- Example prices, us-west-2, paid annually
  ([cloud page](https://betterstack.com/cloud)): 8 vCPU, 8 GB, 160 GB
  NVMe at $0.0841/h ($48.83 a month); 16 vCPU at $0.1714/h. The page
  does not say which rows are shared or dedicated vCPUs; both families
  exist.
- Dell servers in Tier III data centres, ECC RAM, up to 10 Gbps per
  instance; NVMe "in the server" rather than over the network; power-loss
  protection not stated.
- REST API, CLI, Terraform, Pulumi; private networks.
- Regions: Portland, Philadelphia, Prague. 5,000 GB egress included.

**AWS EC2.** Linux instances bill per second with a 60-second minimum
**[unverified]**.
- Local NVMe on the storage-optimised families: i4i (Intel, Nitro SSD),
  i8g (Graviton4) ([i4i](https://aws.amazon.com/ec2/instance-types/i4i),
  [i8g](https://aws.amazon.com/ec2/instance-types/i8g)).
- i4i.large: 2 vCPU, 16 GiB, one 468 GB Nitro SSD, $0.172/h on demand in
  us-east-1 ([DoiT](https://www.doit.com/compute/spot/us-east-1/i4i.large));
  i4i.xlarge doubles both. The instance store is the instance's own, with
  its IOPS stated per size **[unverified]**.
- i8g.4xlarge $1.373/h on demand, $0.563 spot
  ([Vantage](https://instances.vantage.sh/aws/ec2/i8g.4xlarge));
  i4i.2xlarge around $0.69/h on demand in us-east-1 **[unverified]**.
- Spot is cheaper but can be reclaimed mid-run.

## Hourly rounding against price [analysis]

Rounding to whole hours wastes under one hour per server per session.
For four 8-vCPU servers and a four-hour session:

| Provider | Server-hours billed | Cost |
|---|---|---|
| Better Stack (8 vCPU, $0.0841/h) | 16–20 | about $1.35–1.70 |
| AWS i4i.2xlarge (~$0.69/h) | 16 | about $11 |

The rounding costs less than the price gap whenever sessions run longer
than a few minutes. What costs real money is a cluster left running:
teardown belongs in the script, on exit and on interrupt.

## Small nodes [analysis]

Two to four vCPUs per database node are enough; what must not be shared
is the SSD, since every `--ack disk` write waits on it. A small VM on a
shared host usually gets a slice of a drive its neighbours also use, so
its fsync latency moves with their load. AWS i4i.large gives each
instance its own Nitro SSD for $0.172/h: three nodes and a larger load
generator for four hours cost about $3–4. Hetzner and Better Stack are
cheaper but give no such guarantee; check with fsync measurements spread
over a run.

## An average node [analysis]

The benchmarks compare systems on the same hardware, so the relative
numbers matter more than absolute ones, and the hardware should be what
most deployments run: a general-purpose VM with 2–4 vCPUs and 4–8 GB of
memory, not a storage-optimised one. Its disk is one of two kinds, and
fsync latency differs greatly between them:

- local NVMe shared with the host's other VMs (Hetzner Cloud, Better
  Stack Cloud);
- network block storage (EBS gp3 on AWS, and the persistent volumes of
  most managed Kubernetes clusters), slower per fsync and capped at a
  baseline of IOPS and bandwidth **[unverified]**.

Neighbours on a shared host add noise; interleaving the targets' runs
(five per configuration) spreads it over all of them rather than
favouring one. Burstable instances (AWS t-family, shared-vCPU plans that
throttle) are not average under sustained load and would measure their
CPU credits.

## What Zeta should take

- Run routine multi-node benchmarks on average nodes (2–4 dedicated
  vCPUs, 4–8 GB) on an hourly provider, created and deleted by a script
  per session, with the targets' runs interleaved.
- Cover both disk kinds in time: local NVMe and network block storage.
- Measure fsync latency and CPU steal on a fresh server before the first
  run, and record them with the results.
- Use AWS storage-optimised instances for numbers meant to be
  published or compared with other systems' published numbers.

## What Zeta should not take

- Network block storage for the database nodes.
- Shared-vCPU servers for anything measuring tail latency.
