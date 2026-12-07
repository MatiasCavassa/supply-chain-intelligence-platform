CREATE   PROCEDURE dbo.sp_Update_Forecast_Ticket_Status
    @Ticket_Number VARCHAR(25),
    @Ticket_Status VARCHAR(30),
    @Resolution_Notes VARCHAR(2000)
AS
BEGIN
    SET NOCOUNT ON;

    UPDATE dbo.Forecast_Feedback_Tickets
    SET
        Ticket_Status = @Ticket_Status,
        Resolution_Notes = @Resolution_Notes,
        Updated_At = SYSUTCDATETIME()
    WHERE Ticket_Number = @Ticket_Number;

    SELECT Ticket_ID, Ticket_Number, Ticket_Status, Updated_At
    FROM dbo.Forecast_Feedback_Tickets
    WHERE Ticket_Number = @Ticket_Number;
END;

GO