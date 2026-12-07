CREATE PROCEDURE [dbo].[sp_Upsert_Forecast_Ticket]
    @Ticket_Number VARCHAR(25) = NULL,
    @Ticket_Status VARCHAR(30) = NULL,
    @Review_Category VARCHAR(100) = NULL,
    @User_Comments VARCHAR(2000) = NULL,
    @Resolution_Notes VARCHAR(2000) = NULL,
    @Submitted_By VARCHAR(150) = NULL,
    @Source_Channel VARCHAR(50) = NULL,
    @Data_Split VARCHAR(50) = NULL,
    @Model_Name VARCHAR(100) = NULL,
    @Month_Short VARCHAR(20) = NULL,
    @Week_Of_Year INT = NULL,
    @Market VARCHAR(100) = NULL,
    @Order_Region VARCHAR(100) = NULL,
    @Order_Country VARCHAR(100) = NULL,
    @Order_State VARCHAR(100) = NULL,
    @Order_City VARCHAR(100) = NULL,
    @Department_Name VARCHAR(100) = NULL,
    @Category_Name VARCHAR(100) = NULL,
    @Product_Name VARCHAR(200) = NULL,
    @Customer_Country VARCHAR(100) = NULL,
    @Customer_State VARCHAR(100) = NULL,
    @Customer_City VARCHAR(100) = NULL,
    @Customer_Lname VARCHAR(150) = NULL,
    @Shipping_Mode VARCHAR(100) = NULL
AS
BEGIN
    SET NOCOUNT ON;

    DECLARE @Now DATETIME2(3) = SYSUTCDATETIME();
    DECLARE @Clean_Ticket_Number VARCHAR(25) = NULLIF(LTRIM(RTRIM(@Ticket_Number)), '');

    IF @Clean_Ticket_Number IS NULL
    BEGIN
        DECLARE @Next_ID INT;
        DECLARE @Formatted_Ticket_Number VARCHAR(25);
        DECLARE @Clean_Category VARCHAR(100) = COALESCE(NULLIF(LTRIM(RTRIM(@Review_Category)), ''), 'General Forecast Review');
        DECLARE @Clean_Submitter VARCHAR(150) = COALESCE(NULLIF(LTRIM(RTRIM(@Submitted_By)), ''), 'Unknown User');
        DECLARE @Clean_Channel VARCHAR(50) = COALESCE(NULLIF(LTRIM(RTRIM(@Source_Channel)), ''), 'Power BI App');

        SELECT @Next_ID = ISNULL(MAX([Ticket_ID]), 0) + 1
        FROM [dbo].[Forecast_Feedback_Tickets];

        SET @Formatted_Ticket_Number = CONCAT('TCK-', RIGHT(CONCAT('0000', CAST(@Next_ID AS VARCHAR(20))), 4));

        INSERT INTO [dbo].[Forecast_Feedback_Tickets] (
            [Ticket_ID],
            [Ticket_Number],
            [Ticket_Status],
            [Review_Category],
            [User_Comments],
            [Resolution_Notes],
            [Submitted_By],
            [Source_Channel],
            [Created_At],
            [Updated_At],
            [Data_Split],
            [Model_Name],
            [Month_Short],
            [Week_Of_Year],
            [Market],
            [Order_Region],
            [Order_Country],
            [Order_State],
            [Order_City],
            [Department_Name],
            [Category_Name],
            [Product_Name],
            [Customer_Country],
            [Customer_State],
            [Customer_City],
            [Customer_Lname],
            [Shipping_Mode]
        )
        VALUES (
            @Next_ID,
            @Formatted_Ticket_Number,
            'Submitted',
            @Clean_Category,
            @User_Comments,
            NULL,
            @Clean_Submitter,
            @Clean_Channel,
            @Now,
            @Now,
            @Data_Split,
            @Model_Name,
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
            @Shipping_Mode
        );

        SELECT
            @Next_ID AS [Ticket_ID],
            @Formatted_Ticket_Number AS [Ticket_Number],
            'Submitted' AS [Ticket_Status],
            'Created' AS [Action_Result];
    END
    ELSE
    BEGIN
        DECLARE @Existing_Ticket_ID INT;
        DECLARE @Final_Status VARCHAR(30);

        SELECT @Existing_Ticket_ID = [Ticket_ID]
        FROM [dbo].[Forecast_Feedback_Tickets]
        WHERE [Ticket_Number] = @Clean_Ticket_Number;

        UPDATE [dbo].[Forecast_Feedback_Tickets]
        SET
            [Ticket_Status] = COALESCE(NULLIF(LTRIM(RTRIM(@Ticket_Status)), ''), [Ticket_Status]),
            [Resolution_Notes] = COALESCE(NULLIF(LTRIM(RTRIM(@Resolution_Notes)), ''), [Resolution_Notes]),
            [Updated_At] = @Now
        WHERE [Ticket_Number] = @Clean_Ticket_Number;

        SELECT @Final_Status = [Ticket_Status]
        FROM [dbo].[Forecast_Feedback_Tickets]
        WHERE [Ticket_Number] = @Clean_Ticket_Number;

        SELECT
            @Existing_Ticket_ID AS [Ticket_ID],
            @Clean_Ticket_Number AS [Ticket_Number],
            @Final_Status AS [Ticket_Status],
            'Updated' AS [Action_Result];
    END
END;
GO