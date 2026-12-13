"""Repository for ParkingLot and ParkingFeeRule operations."""

from __future__ import annotations

from typing import TYPE_CHECKING

from sqlalchemy import select

from src.models.parking_fee_kind import ParkingFeeKind
from src.models.parking_fee_rule import ParkingFeeRule
from src.models.parking_lot import ParkingLot

if TYPE_CHECKING:
    from sqlalchemy.orm import Session


class ParkingLotRepository:
    """ParkingLotRepository class."""

    def __init__(self, session: Session) -> None:
        """Initialize a new instance.

        Args:
            session: Session.
            session: Session.

        """
        self.session = session

    def save(self, data: dict) -> ParkingLot:
        """Save save.

        Args:
            data: Data.
            data: Data.
            data: Data.

        Returns:
            ParkingLot instance.

        """
        stadium_id = data["stadium_id"]

        name = data["name"]
        stmt = select(ParkingLot).where(
            ParkingLot.stadium_id == stadium_id,
            ParkingLot.name == name,
        )
        existing = self.session.execute(stmt).scalar_one_or_none()
        if existing:
            for key, value in data.items():
                if key not in ("stadium_id", "name") and value is not None:
                    setattr(existing, key, value)
            return existing
        new_record = ParkingLot(**data)
        self.session.add(new_record)
        self.session.flush()
        return new_record

    def get_by_stadium(self, stadium_id: str) -> list[ParkingLot]:
        """Get by stadium.

        Args:
            stadium_id: Stadium ID.
            stadium_id: Stadium ID.
            stadium_id: Stadium ID.

        Returns:
            List of results.

        """
        stmt = (
            select(ParkingLot).where(ParkingLot.stadium_id == stadium_id).order_by(ParkingLot.lot_type, ParkingLot.name)
        )
        return list(self.session.execute(stmt).scalars().all())

    def bulk_save(self, records: list[dict]) -> int:
        """Save bulk.

        Args:
            records: Records.
            records: Records.
            records: Records.

        Returns:
            Integer result.

        """
        count = 0

        for data in records:
            self.save(data)
            count += 1
        return count


class ParkingFeeRuleRepository:
    """ParkingFeeRuleRepository class."""

    def __init__(self, session: Session) -> None:
        """Initialize a new instance.

        Args:
            session: Session.
            session: Session.

        """
        self.session = session

    def save(self, data: dict) -> ParkingFeeRule:
        """Save save.

        Args:
            data: Data.
            data: Data.
            data: Data.

        Returns:
            ParkingFeeRule instance.

        """
        lot_id = data["parking_lot_id"]

        vehicle = data["vehicle_type"]
        stmt = select(ParkingFeeRule).where(
            ParkingFeeRule.parking_lot_id == lot_id,
            ParkingFeeRule.vehicle_type == vehicle,
        )
        existing = self.session.execute(stmt).scalar_one_or_none()
        if existing:
            for key, value in data.items():
                if key not in ("parking_lot_id", "vehicle_type") and value is not None:
                    setattr(existing, key, value)
            return existing
        new_record = ParkingFeeRule(**data)
        self.session.add(new_record)
        return new_record

    def get_by_lot(self, parking_lot_id: int) -> list[ParkingFeeRule]:
        """Get by lot.

        Args:
            parking_lot_id: Parking Lot ID.
            parking_lot_id: Parking Lot ID.
            parking_lot_id: Parking Lot ID.

        Returns:
            List of results.

        """
        stmt = (
            select(ParkingFeeRule)
            .where(ParkingFeeRule.parking_lot_id == parking_lot_id)
            .order_by(ParkingFeeRule.vehicle_type)
        )
        return list(self.session.execute(stmt).scalars().all())


class ParkingFeeKindRepository:
    """ParkingFeeKindRepository class."""

    def __init__(self, session: Session) -> None:
        """Initialize a new instance.

        Args:
            session: Session.

        """
        self.session = session

    def save(self, data: dict) -> ParkingFeeKind:
        """Upsert a fee kind row for one lot.

        Args:
            data: Data carrying ``parking_lot_id``, ``fee_kind``, ``amount_krw``.

        Returns:
            ParkingFeeKind instance.

        """
        lot_id = data["parking_lot_id"]
        kind = data["fee_kind"]
        stmt = select(ParkingFeeKind).where(
            ParkingFeeKind.parking_lot_id == lot_id,
            ParkingFeeKind.fee_kind == kind,
        )
        existing = self.session.execute(stmt).scalar_one_or_none()
        if existing:
            for key, value in data.items():
                if key not in ("parking_lot_id", "fee_kind") and value is not None:
                    setattr(existing, key, value)
            return existing
        new_record = ParkingFeeKind(**data)
        self.session.add(new_record)
        # Flush now, as ``ParkingLotRepository.save`` does. ``SessionLocal`` runs
        # with ``autoflush=False``, so without this the ``select`` above cannot
        # see a still-pending row: a second save of the same kind in one
        # transaction inserted a duplicate and the commit died on
        # ``uq_parking_fee_kind`` (the LG parking save, nightly from 2026-12-05).
        self.session.flush()
        return new_record

    def get_by_lot(self, parking_lot_id: int) -> list[ParkingFeeKind]:
        """Get fee kinds by lot.

        Args:
            parking_lot_id: Parking Lot ID.

        Returns:
            List of fee kind rows.

        """
        stmt = (
            select(ParkingFeeKind)
            .where(ParkingFeeKind.parking_lot_id == parking_lot_id)
            .order_by(ParkingFeeKind.fee_kind)
        )
        return list(self.session.execute(stmt).scalars().all())
