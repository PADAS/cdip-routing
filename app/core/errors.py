class ReferenceDataError(Exception):
    pass


class RouteGoneError(Exception):
    """The portal answered 404 for a route: it was deleted or superseded."""


class TransformerNotFound(Exception):
    pass


class CAConflictException(Exception):
    pass


class IndeterminableCAException(Exception):
    pass


class ObservationUUIDValueException(Exception):
    pass
