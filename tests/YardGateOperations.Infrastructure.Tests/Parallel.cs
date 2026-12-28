using Xunit.Sdk;
using Xunit.v3;

// Every test has its own topic and consumer group, and spends most of its time waiting for the broker.
[assembly: Parallelization(Mode = ParallelMode.All, MaxThreads = 16)]
