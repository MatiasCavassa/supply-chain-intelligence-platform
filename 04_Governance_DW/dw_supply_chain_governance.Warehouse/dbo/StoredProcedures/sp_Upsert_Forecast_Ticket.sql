CREATE   PROCEDURE dbo.sp_Upsert_Forecast_Ticket
    @Ticket_Number VARCHAR(25) = NULL,
    @Data_Split VARCHAR(30) = NULL,
    @Model_Name VARCHAR(100) = NULL,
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
    @Review_Category VARCHAR(100) = NULL,
    @User_Comments VARCHAR(2000) = NULL,
    @Ticket_Status VARCHAR(30) = NULL,
    @Resolution_Notes VARCHAR(2000) = NULL,
    @Submitted_By VARCHAR(150) = NULL,
    @Source_Channel VARCHAR(50) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @Now DATETIME2(3) = SYSUTCDATETIME();
    DECLARE @CleanTicketNumber VARCHAR(25) = NULLIF(LTRIM(RTRIM(@Ticket_Number)), '');

    -- CASE 1: CREATE NEW TICKET
    IF @CleanTicketNumber IS NULL
    BEGIN
        DECLARE @NextID INT;
        DECLARE @NewTicketNumber VARCHAR(25);

        SELECT @NextID = ISNULL(MAX(Ticket_ID), 0) + 1
        FROM dbo.Forecast_Feedback_Tickets;

        SET @NewTicketNumber = 'TCK-' + RIGHT('0000' + CAST(@NextID AS VARCHAR(10)), 4);

        INSERT INTO dbo.Forecast_Feedback_Tickets (
            Ticket_ID, Ticket_Number, Data_Split, Model_Name, Month_Short, Week_Of_Year,
            Market, Order_Region, Order_Country, Order_State, Order_City,
            Department_Name, Category_Name, Product_Name,
            Customer_Country, Customer_State, Customer_City, Customer_Lname,
            Shipping_Mode, Review_Category, User_Comments,
            Ticket_Status, Resolution_Notes, Submitted_By, Source_Channel,
            Created_At, Updated_At
        )
        VALUES (
            @NextID,
            @NewTicketNumber,
            NULLIF(LTRIM(RTRIM(@Data_Split)), ''),
            NULLIF(LTRIM(RTRIM(@Model_Name)), ''),
            NULLIF(LTRIM(RTRIM(@Month_Short)), ''),
            NULLIF(LTRIM(RTRIM(@Week_Of_Year)), ''),
            NULLIF(LTRIM(RTRIM(@Market)), ''),
            NULLIF(LTRIM(RTRIM(@Order_Region)), ''),
            NULLIF(LTRIM(RTRIM(@Order_Country)), ''),
            NULLIF(LTRIM(RTRIM(@Order_State)), ''),
            NULLIF(LTRIM(RTRIM(@Order_City)), ''),
            NULLIF(LTRIM(RTRIM(@Department_Name)), ''),
            NULLIF(LTRIM(RTRIM(@Category_Name)), ''),
            NULLIF(LTRIM(RTRIM(@Product_Name)), ''),
            NULLIF(LTRIM(RTRIM(@Customer_Country)), ''),
            NULLIF(LTRIM(RTRIM(@Customer_State)), ''),
            NULLIF(LTRIM(RTRIM(@Customer_City)), ''),
            NULLIF(LTRIM(RTRIM(@Customer_Lname)), ''),
            NULLIF(LTRIM(RTRIM(@Shipping_Mode)), ''),
            ISNULL(NULLIF(LTRIM(RTRIM(@Review_Category)), ''), 'General Forecast Review'),
            NULLIF(LTRIM(RTRIM(@User_Comments)), ''),
            'Submitted',
            NULL,
            ISNULL(NULLIF(LTRIM(RTRIM(@Submitted_By)), ''), 'Unknown User'),
            ISNULL(NULLIF(LTRIM(RTRIM(@Source_Channel)), ''), 'Power BI App'),
            @Now,
            @Now
        );

        SELECT @NextID AS Ticket_ID, @NewTicketNumber AS Ticket_Number, 'Submitted' AS Ticket_Status, 'Created' AS Action_Result;
    END
    -- CASE 2: UPDATE EXISTING TICKET STATUS & RESOLUTION
    ELSE
    BEGIN
        UPDATE dbo.Forecast_Feedback_Tickets
        SET
            Ticket_Status = ISNULL(NULLIF(LTRIM(RTRIM(@Ticket_Status)), ''), Ticket_Status),
            Resolution_Notes = ISNULL(NULLIF(LTRIM(RTRIM(@Resolution_Notes)), ''), Resolution_Notes),
            Updated_At = @Now
        WHERE Ticket_Number = @CleanTicketNumber;

        SELECT Ticket_ID, Ticket_Number, Ticket_Status, 'Updated' AS Action_Result
        FROM dbo.Forecast_Feedback_Tickets
        WHERE Ticket_Number = @CleanTicketNumber;
    END
END;

GO