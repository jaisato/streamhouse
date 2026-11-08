"""Enumerations of the event contracts.

Every member is named exactly as its wire value, so the OCPP 1.6 identifiers can be checked against
the specification verbatim and ``Enum(value)`` and ``Enum.<name>`` never disagree.
"""

from enum import StrEnum

#: The ``fault`` value the simulator writes in its manifest for a record it corrupted on purpose
#: (``streamhouse.producer.faults.FaultKind.MALFORMED``). It lives here so that readers of the
#: manifest, such as the reconciler, do not import the simulator and its ``producer`` extra.
MALFORMED_FAULT = "MALFORMED"


class EventType(StrEnum):
    """Kind of event: the ``event_type`` field, which selects the model that validates a message."""

    MeterValues = "MeterValues"
    StatusNotification = "StatusNotification"
    Heartbeat = "Heartbeat"
    SessionStarted = "SessionStarted"
    SessionEnded = "SessionEnded"
    PaymentReceipt = "PaymentReceipt"


class ChargePointStatus(StrEnum):
    """OCPP 1.6 ``ChargePointStatus``: the state of a connector (or of the whole charge point)."""

    Available = "Available"
    Preparing = "Preparing"
    Charging = "Charging"
    SuspendedEVSE = "SuspendedEVSE"
    SuspendedEV = "SuspendedEV"
    Finishing = "Finishing"
    Reserved = "Reserved"
    Unavailable = "Unavailable"
    Faulted = "Faulted"


class ChargePointErrorCode(StrEnum):
    """OCPP 1.6 ``ChargePointErrorCode``; ``NoError`` accompanies a status without a fault."""

    ConnectorLockFailure = "ConnectorLockFailure"
    EVCommunicationError = "EVCommunicationError"
    GroundFailure = "GroundFailure"
    HighTemperature = "HighTemperature"
    InternalError = "InternalError"
    LocalListConflict = "LocalListConflict"
    NoError = "NoError"
    OtherError = "OtherError"
    OverCurrentFailure = "OverCurrentFailure"
    PowerMeterFailure = "PowerMeterFailure"
    PowerSwitchFailure = "PowerSwitchFailure"
    ReaderFailure = "ReaderFailure"
    ResetFailure = "ResetFailure"
    UnderVoltage = "UnderVoltage"
    OverVoltage = "OverVoltage"
    WeakSignal = "WeakSignal"


class StopReason(StrEnum):
    """OCPP 1.6 ``Reason`` of a ``StopTransaction``: why a charging session ended."""

    EmergencyStop = "EmergencyStop"
    EVDisconnected = "EVDisconnected"
    HardReset = "HardReset"
    Local = "Local"
    Other = "Other"
    PowerLoss = "PowerLoss"
    Reboot = "Reboot"
    Remote = "Remote"
    SoftReset = "SoftReset"
    UnlockCommand = "UnlockCommand"
    DeAuthorized = "DeAuthorized"


class IdTagType(StrEnum):
    """How the driver identified at the charge point."""

    RFID = "RFID"
    APP = "APP"
    PLUG_AND_CHARGE = "PLUG_AND_CHARGE"


class PaymentMethod(StrEnum):
    """How a session was paid."""

    CARD = "CARD"
    APP_WALLET = "APP_WALLET"
    RFID_CONTRACT = "RFID_CONTRACT"


class PaymentStatus(StrEnum):
    """State of the payment a receipt reports."""

    CAPTURED = "CAPTURED"
    FAILED = "FAILED"
    REFUNDED = "REFUNDED"
