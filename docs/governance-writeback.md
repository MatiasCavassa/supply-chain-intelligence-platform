# Feedback Triage & Write-Back Governance

## Overview
The feedback governance layer stores user review submissions and resolution tracking for forecast and operational insights in `dbo.Forecast_Feedback_Tickets` and handles ticket creation and triage updates through `dbo.sp_Upsert_Forecast_Ticket`. Rather than calling the stored procedure directly from end users, writes are triggered through a **Power Automate flow** from the **Canvas App** and a corresponding workflow/action in the **Copilot Studio agent**.

## Trigger & Integration Flow
- **Canvas App -> Power Automate -> Stored Procedure:** Users submit or triage forecast feedback tickets inside the Canvas App, which calls a Power Automate flow to execute `dbo.sp_Upsert_Forecast_Ticket` against the governance warehouse.
- **Copilot Studio Agent Workflow:** A workflow/action within the Copilot Studio agent also invokes `dbo.sp_Upsert_Forecast_Ticket` (via Power Automate/flow integration), allowing tickets to be created or updated conversationally alongside the webchat experience (`Copilot Chat Iframe`).

## Canvas App, Power Automate & Copilot Studio Workflow
- **Power Apps Canvas App:** Provides the user interface for submitting forecast/operational review tickets and performing ticket triage (`Ticket_Status` and `Resolution_Notes`) alongside dimensional context.
- **Power Automate Flow (Canvas App Write-Back):** Triggered by actions in the Canvas App to execute `dbo.sp_Upsert_Forecast_Ticket` against the governance warehouse, assigning sequential `TCK-XXXX` numbers on new tickets or updating status, notes, and `Updated_At` on existing tickets.
- **Fabric Data Agent:** Serves as the underlying child/data agent grounded on the analytical semantic model to answer data-driven questions.
- **Copilot Studio Agent & Agent Workflow:** Delivers conversational assistance in the portal (`Copilot Chat Iframe`) backed by the Fabric Data Agent, and uses an internal workflow/action (via Power Automate/flow) to invoke `dbo.sp_Upsert_Forecast_Ticket` when creating or updating tickets through conversation.

## Repository SQL Files
- `sql/Forecast_Feedback_Tickets.sql` — Creates `[dbo].[Forecast_Feedback_Tickets]` and defines primary key constraint `PK_Forecast_Feedback_Tickets` (`Ticket_ID`, nonclustered, `NOT ENFORCED`).
- `sql/sp_Upsert_Forecast_Ticket.sql` — Creates `dbo.sp_Upsert_Forecast_Ticket` supporting both ticket creation and status/resolution updates.

## Table Schema (`dbo.Forecast_Feedback_Tickets`)
- **Ticket Identity & Workflow:** `Ticket_ID` (`INT`, non-null PK), `Ticket_Number` (`VARCHAR(25)`, formatted as `TCK-XXXX`), `Ticket_Status` (`VARCHAR(30)`, non-null), `Review_Category` (`VARCHAR(100)`), `User_Comments` (`VARCHAR(2000)`), `Resolution_Notes` (`VARCHAR(2000)`), `Submitted_By` (`VARCHAR(150)`), `Source_Channel` (`VARCHAR(50)`), `Created_At` (`DATETIME2(3)`), and `Updated_At` (`DATETIME2(3)`).
- **Context & Dimensional Attributes:** `Data_Split`, `Model_Name`, `Month_Short`, `Week_Of_Year`, `Market`, `Order_Region`, `Order_Country`, `Order_State`, `Order_City`, `Department_Name`, `Category_Name`, `Product_Name`, `Customer_Country`, `Customer_State`, `Customer_City`, `Customer_Lname`, and `Shipping_Mode`.

## Stored Procedure Behavior (`dbo.sp_Upsert_Forecast_Ticket`)
- **Create Path (`@Ticket_Number` is `NULL` or blank after trim):** Computes the next `Ticket_ID` (`ISNULL(MAX(Ticket_ID), 0) + 1`), formats `Ticket_Number` as `TCK-0001` style zero-padded IDs, sets `Ticket_Status = 'Submitted'`, `Resolution_Notes = NULL`, defaults blank `Review_Category` to `'General Forecast Review'`, `Submitted_By` to `'Unknown User'`, and `Source_Channel` to `'Power BI App'`, stamps UTC timestamps via `SYSUTCDATETIME()`, and returns `Ticket_ID`, `Ticket_Number`, `'Submitted'`, and `'Created'`.
- **Update Path (`@Ticket_Number` provided):** Updates non-blank `Ticket_Status` and `Resolution_Notes` (preserving existing values when omitted/blank), refreshes `Updated_At` to `SYSUTCDATETIME()`, and returns `Ticket_ID`, `Ticket_Number`, `Ticket_Status`, and `'Updated'`.