package com.yogish.camunda.starterservice.service;

import com.yogish.camunda.starterservice.dto.response.InstanceStartResponseDto;

public interface InstanceService {
    InstanceStartResponseDto startInstance(StartInstanceCommand command);
}
