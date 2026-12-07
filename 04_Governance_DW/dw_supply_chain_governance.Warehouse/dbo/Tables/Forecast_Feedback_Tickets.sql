CREATE TABLE [dbo].[Forecast_Feedback_Tickets] (
    [Ticket_ID]        INT            NOT NULL,
    [Ticket_Number]    VARCHAR (25)   NOT NULL,
    [Data_Split]       VARCHAR (30)   NULL,
    [Model_Name]       VARCHAR (100)  NULL,
    [Month_Short]      VARCHAR (20)   NULL,
    [Week_Of_Year]     VARCHAR (20)   NULL,
    [Market]           VARCHAR (50)   NULL,
    [Order_Region]     VARCHAR (50)   NULL,
    [Order_Country]    VARCHAR (50)   NULL,
    [Order_State]      VARCHAR (50)   NULL,
    [Order_City]       VARCHAR (50)   NULL,
    [Department_Name]  VARCHAR (100)  NULL,
    [Category_Name]    VARCHAR (100)  NULL,
    [Product_Name]     VARCHAR (200)  NULL,
    [Customer_Country] VARCHAR (100)  NULL,
    [Customer_State]   VARCHAR (100)  NULL,
    [Customer_City]    VARCHAR (100)  NULL,
    [Customer_Lname]   VARCHAR (100)  NULL,
    [Shipping_Mode]    VARCHAR (50)   NULL,
    [Review_Category]  VARCHAR (100)  NULL,
    [User_Comments]    VARCHAR (2000) NULL,
    [Ticket_Status]    VARCHAR (30)   NOT NULL,
    [Resolution_Notes] VARCHAR (2000) NULL,
    [Submitted_By]     VARCHAR (150)  NULL,
    [Source_Channel]   VARCHAR (50)   NULL,
    [Created_At]       DATETIME2 (3)  NOT NULL,
    [Updated_At]       DATETIME2 (3)  NOT NULL
);


GO

ALTER TABLE [dbo].[Forecast_Feedback_Tickets]
    ADD CONSTRAINT [PK_Forecast_Feedback_Tickets] PRIMARY KEY NONCLUSTERED ([Ticket_ID] ASC) NOT ENFORCED;


GO