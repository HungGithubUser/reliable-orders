using System.Runtime.CompilerServices;

/// Only in this lab copy: switches the check for two quantities on for every test and for the programs they start.
static class SwitchOn
{
    [ModuleInitializer]
    internal static void Set() => Environment.SetEnvironmentVariable("TWO_QUANTITIES", "1");
}
