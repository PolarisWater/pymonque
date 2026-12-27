"""Distributions: how long a scheduler waits between two beats, drawn at random."""

import math
import random
from datetime import timedelta

from pydantic import NonNegativeFloat, PositiveFloat

from .calls import CallSpec, Functions, argumentsOf, declared


DAY = 86400


class BaseDistributions:
    """The built-in distributions. Subclass it to add your own: static methods that return the time to the
    next beat, a timedelta above 0. Every one here takes how many beats a day it makes on average."""

    @staticmethod
    def constant(dailyFrequency: PositiveFloat) -> timedelta:
        return timedelta(seconds=DAY / dailyFrequency)

    @staticmethod
    def normal(dailyFrequency: PositiveFloat, stdFraction: NonNegativeFloat) -> timedelta:
        mean = DAY / dailyFrequency

        # a wide spread also draws below zero, so it is cut off above it, which makes the mean a little longer
        return timedelta(seconds=max(random.gauss(mean, mean * stdFraction), mean / 100))

    @staticmethod
    def lognormal(dailyFrequency: PositiveFloat, sigma: NonNegativeFloat) -> timedelta:
        mean = DAY / dailyFrequency

        # shifted so that the mean, not the median, matches the frequency
        return timedelta(seconds=random.lognormvariate(math.log(mean) - sigma ** 2 / 2, sigma))

    @staticmethod
    def exponential(dailyFrequency: PositiveFloat) -> timedelta:
        return timedelta(seconds=random.expovariate(dailyFrequency / DAY))


class Distributions(Functions):
    """The distributions of an app."""

    def __init__(self, registry: type[BaseDistributions]):
        functions = {
            name: method.__func__ for name, method in declared(registry, staticmethod).items() if not name.startswith("_")
        }

        super().__init__("distribution", functions, {name: argumentsOf(func) for name, func in functions.items()})

    def gen(self, distribution: CallSpec) -> timedelta:
        """Draw an interval."""

        interval = self.run(distribution)

        # a scheduler that does not move forward would emit for ever
        if not isinstance(interval, timedelta) or interval <= timedelta(0):
            raise ValueError(f"{distribution!r} gave {interval!r}, not a timedelta above 0")

        return interval
