# Notification contract review

Reviewed TypeScript notification contracts, Notifications and tests before
implementation. Notifications are application-owned type/channel/scope/key/render
policies. Resolve and deduplicate every recipient before any delivery (max100).
Distinct channels are in-app/mail. Renderers return data; service executes inbox
first then immediate mail, preserving accepted earlier outcomes if later delivery
fails. Omitted renderers for selected channels fail. A stable business key derives
mail identity SHA256(JSON([type,key,userId])) unless renderer provides one. No
implicit background job, cross-channel transaction or exactly-once delivery.
