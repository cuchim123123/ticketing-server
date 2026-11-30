package ticketing.admission.modules.waitingroom.application.queries.getmyqueuestatus;

import ticketing.admission.modules.waitingroom.application.models.CustomerQueueStatusView;

public record GetMyQueueStatusResult(CustomerQueueStatusView status) {}
