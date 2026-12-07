CREATE   PROCEDURE dbo.sp_Create_Forecast_Ticket
    @Data_Split VARCHAR(20) = NULL,
    @Month_Short VARCHAR(20) = NULL,
    @Week_Of_Year VARCHAR(20) = NULL,
    @Market VARCHAR(50) = NULL,
    @Order_Region VARCHAR(50) = NULL,
    @Order_Country VARCHAR(50) = NULL,
    @Order_State VARCHAR(50) = NULL,
    @Order_City VARCHAR(50) = NULL,
    @Department_Name VARCHAR(100) = NULL,
    @Category_Name VARCHAR(100) = NULL,
    @Product_Name VARCHAR(200) = NULL,
    @Customer_Country VARCHAR(100) = NULL,
    @Customer_State VARCHAR(100) = NULL,
    @Customer_City VARCHAR(100) = NULL,
    @Customer_Lname VARCHAR(100) = NULL,
    @Shipping_Mode VARCHAR(50) = NULL,
    @Review_Category VARCHAR(100),
    @User_Comments VARCHAR(2000) = NULL,
    @Submitted_By VARCHAR(150),
    @Source_Channel VARCHAR(50)
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @NextID INT;
    DECLARE @NewTicketNumber VARCHAR(25);
    DECLARE @Now DATETIME2(3) = SYSUTCDATETIME();

    SELECT @NextID = ISNULL(MAX(Ticket_ID), 0) + 1
    FROM dbo.Forecast_Feedback_Tickets;

    SET @NewTicketNumber = 'TCK-' + RIGHT('0000' + CAST(@NextID AS VARCHAR(10)), 4);

    INSERT INTO dbo.Forecast_Feedback_Tickets (
        Ticket_ID,
        Ticket_Number,
        Data_Split,
        Month_Short,
        Week_Of_Year,
        Market,
        Order_Region,
        Order_Country,
        Order_State,
        Order_City,
        Department_Name,
        Category_Name,
        Product_Name,
        Customer_Country,
        Customer_State,
        Customer_City,
        Customer_Lname,
        Shipping_Mode,
        Review_Category,
        User_Comments,
        Ticket_Status,
        Resolution_Notes,
        Submitted_By,
        Source_Channel,
        Created_At,
        Updated_At
    )
    VALUES (
        @NextID,
        @NewTicketNumber,
        @Data_Split,
        @Month_Short,
        @Week_Of_Year,
        @Market,
        @Order_Region,
        @Order_Country,
        @Order_State,
        @Order_City,
        @Department_Name,
        @Category_Name,
        @Product_Name,
        @Customer_Country,
        @Customer_State,
        @Customer_City,
        @Customer_Lname,
        @Shipping_Mode,
        @Review_Category,
        @User_Comments,
        'Submitted',
        NULL,
        @Submitted_By,
        @Source_Channel,
        @Now,
        @Now
    );

    SELECT @NextID AS Ticket_ID, @NewTicketNumber AS Ticket_Number, 'Submitted' AS Ticket_Status;
END;

GO