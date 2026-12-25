namespace OrderEmails;

public record Product(string Code, string Name, int PerBox, string CountedIn, int UsualMax);
public record Customer(string Number, string Email);
public record Email(string MessageId, string From, string Subject, string Body);

// What the model proposes. The "words" are copied from the email, so that code can check them.
public record Answer(string Kind, List<ProposedOrder> Orders, List<string> OtherRequests);
public record ProposedOrder(List<ProposedLine> Lines);
public record ProposedLine(string? Code, string? ProductWords, int? Quantity, string? QuantityWords, string? Unit, string? UnitWords);

// What code decides: orders to enter, or the reason why a person must look.
public record OrderLine(string Code, int Quantity);
public record Decision(List<List<OrderLine>> Orders, string? Reason);

public record Settings(string Database, string OldSystem, TimeSpan OldSystemTimeout, TimeSpan ModelRetryAfter);
