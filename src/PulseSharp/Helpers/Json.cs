using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace PulseSharp.Helpers;

internal sealed class Json
{
    private JsonSerializerOptions _options = WithResolver(new JsonSerializerOptions(JsonSerializerDefaults.Web));

    public void Use(JsonSerializerOptions options)
    {
        _options = WithResolver(new JsonSerializerOptions(options));
    }

    public byte[] Serialize(object value)
    {
        var data = JsonSerializer.SerializeToUtf8Bytes(value, _options.GetTypeInfo(value.GetType()));

        if (ZeroCharacter.IsIn(data))
        {
            throw new ArgumentException($"The data of {value.GetType().Name} contains the character \\0, which can't be saved. Remove it first.", nameof(value));
        }

        return data;
    }

    public T Deserialize<T>(byte[] data)
    {
        var typeInfo = (JsonTypeInfo<T>)_options.GetTypeInfo(typeof(T));

        return JsonSerializer.Deserialize(data, typeInfo)
            ?? throw new JsonException($"The stored data is null and can't become a {typeof(T).Name}.");
    }

    public object Deserialize(byte[] data, Type type)
    {
        return JsonSerializer.Deserialize(data, _options.GetTypeInfo(type))
            ?? throw new JsonException($"The stored data is null and can't become a {type.Name}.");
    }

    private static JsonSerializerOptions WithResolver(JsonSerializerOptions options)
    {
        options.TypeInfoResolver ??= DefaultResolver();

        return options;
    }

    [UnconditionalSuppressMessage(
        "Trimming",
        "IL2026",
        Justification = "The reflection resolver is used only when JsonSerializer.IsReflectionEnabledByDefault is true. Trimmed and Native AOT apps turn it off and pass a source-generated resolver through PulseSharpBuilder.Advanced.JsonOptions."
    )]
    [UnconditionalSuppressMessage(
        "AOT",
        "IL3050",
        Justification = "The reflection resolver is used only when JsonSerializer.IsReflectionEnabledByDefault is true. Trimmed and Native AOT apps turn it off and pass a source-generated resolver through PulseSharpBuilder.Advanced.JsonOptions."
    )]
    private static IJsonTypeInfoResolver DefaultResolver()
    {
        return JsonSerializer.IsReflectionEnabledByDefault
            ? new DefaultJsonTypeInfoResolver()
            : JsonTypeInfoResolver.Combine();
    }
}
