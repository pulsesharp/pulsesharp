using PulseSharp.LongRun;

if (args is ["worker", var name])
{
    await using var database = new TestDatabase(WorkerProcess.ServerFromLongRunner());

    await Worker.Run(name, database);

    return 0;
}

var passed = await new LongRunner(LongRunOptions.From(args)).Run();

return passed ? 0 : 1;
