from uuid import UUID

from shopflow_common.events.orders import _Event


class ReservationExpiredV1(_Event):
    reservation_id: UUID
    order_id: UUID
