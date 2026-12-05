using DynamoDbLite.Expressions;

namespace DynamoDbLite.Tests.Expressions;

// Expected forms are what DynamoDB Local returns for each key.
public sealed class CanonicalNumberTests
{
    [Theory]
    [InlineData("1", "1")]
    [InlineData("1.0", "1")]
    [InlineData("1e0", "1")]
    [InlineData("01", "1")]
    [InlineData("0.1E1", "1")]
    [InlineData("0", "0")]
    [InlineData("-0", "0")]
    [InlineData("-0.0", "0")]
    [InlineData("-1.50", "-1.5")]
    [InlineData("+2", "2")]
    [InlineData(".5", "0.5")]
    [InlineData("5.", "5")]
    [InlineData("1.5E-3", "0.0015")]
    [InlineData("1E+20", "100000000000000000000")]
    [InlineData("12345678901234567890123456789012345678", "12345678901234567890123456789012345678")]
    [InlineData("1E-130", "0.0000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000001")]
    [InlineData("9.9E+125", "990000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000000")]
    public void CanonicalNumber_ReturnsDynamoDbForm(string text, string expected) =>
        Assert.Equal(expected, KeyHelper.CanonicalNumber(text));

    [Theory]
    [InlineData("")]
    [InlineData("-")]
    [InlineData("abc")]
    [InlineData("1x")]
    [InlineData("1e")]
    public void CanonicalNumber_NotANumber_ReturnsText(string text) =>
        Assert.Equal(text, KeyHelper.CanonicalNumber(text));
}
