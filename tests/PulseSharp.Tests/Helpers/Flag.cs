namespace PulseSharp.Tests;

internal sealed class Flag
{
    private volatile bool _isSet;

    public bool IsSet => _isSet;

    public void Set()
    {
        _isSet = true;
    }
}
