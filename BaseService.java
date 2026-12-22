package com.accelario.masking.services;

import lombok.extern.slf4j.Slf4j;

/**
 * @author ashalimov
 */
@Slf4j
public class BaseService {

  protected final EventService eventService;

  public BaseService(EventService eventService) {
    this.eventService = eventService;
  }
}
