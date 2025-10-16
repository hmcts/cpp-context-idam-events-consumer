# IdAM Events Consumer

 - Consumes events produced by IDAM services components.
 - Transform messages from IDAM's activeQM queue:IDAM_INBOUND into Json payload
 - POST transformed payload to CPP endpoint staging-event-api/event/api/rest/staging/identity.event
 - More at https://tools.hmcts.net/confluence/display/CPPDEV/IDAM
# Making changes
 - This context is just a wrapper around jars released by the IDAM team
 - Changes in this context should be minimal and will mostly be only version change in pom.xml

## Useful commands

**Build project**

    mvn clean install

**Test project**

    mvn test

**Run project**

    service-server/go
    
**Run OWASP checks manually**

    mvn dependency-check:check