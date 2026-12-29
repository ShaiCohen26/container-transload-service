using Xunit;

namespace YardGateOperations.Domain.Tests;

public class ValueObjectTests
{
	[Fact]
	public void Two_shipment_ids_with_the_same_value_are_equal()
	{
		var shipmentId = ShipmentId.Create("SH-1042").Value;

		Assert.Equal(ShipmentId.Create("SH-1042").Value, shipmentId);
		Assert.Equal("SH-1042", shipmentId.ToString());
	}

	[Theory]
	[InlineData(null)]
	[InlineData("")]
	[InlineData(" ")]
	public void An_empty_shipment_id_is_refused(string? value) =>
		Assert.Equal(ShipmentId.Invalid, ShipmentId.Create(value).Error!.Code);

	[Fact]
	public void A_message_id_keeps_its_value()
	{
		var value = Guid.NewGuid();

		Assert.Equal(value, MessageId.Create(value).Value.Value);
	}

	[Fact]
	public void An_empty_message_id_is_refused() =>
		Assert.Equal(MessageId.Invalid, MessageId.Create(Guid.Empty).Error!.Code);

	[Fact]
	public void An_empty_error_code_throws() =>
		Assert.Throws<ArgumentException>(() => new ErrorCode(" "));
}
