package com.github.maximtereshchenko.jflow.specifications;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nimbusds.jose.JOSEException;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import io.serverlessworkflow.api.types.*;
import io.serverlessworkflow.types.Errors;
import io.temporal.failure.ApplicationFailure;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Clock;
import java.time.Instant;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

final class Authentication {

    private final ApplicationFailures applicationFailures;
    private final Uris uris;
    private final Uuids uuids;
    private final ObjectMapper objectMapper;
    private final HttpClient httpClient;
    private final Random random;
    private final Clock clock;

    Authentication(
        ApplicationFailures applicationFailures,
        Uris uris,
        Uuids uuids,
        ObjectMapper objectMapper,
        HttpClient httpClient,
        Random random,
        Clock clock
    ) {
        this.applicationFailures = applicationFailures;
        this.uris = uris;
        this.uuids = uuids;
        this.objectMapper = objectMapper;
        this.httpClient = httpClient;
        this.random = random;
        this.clock = clock;
    }

    HttpRequest.Builder authenticated(
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest.Builder httpRequestBuilder,
        byte[] body,
        ReferenceableAuthenticationPolicy referenceableAuthenticationPolicy,
        JsonNode input
    ) {
        if (referenceableAuthenticationPolicy == null) {
            return httpRequestBuilder;
        }
        return authenticated(
            reusableComponents,
            startedTaskDescriptor,
            httpRequestBuilder,
            body,
            authenticationPolicyUnion(reusableComponents, referenceableAuthenticationPolicy),
            input
        );
    }

    private String a1(
        MessageDigest messageDigest,
        DigestAuthParameters digestAuthParameters,
        DigestAuthenticationProperties digestAuthenticationProperties,
        String cnonce
    ) {
        var a1 = hash(
            messageDigest,
            digestAuthenticationProperties.getUsername(),
            digestAuthParameters.realm(),
            digestAuthenticationProperties.getPassword()
        );
        if (digestAuthParameters.algorithm().isSess()) {
            return hash(messageDigest, a1, digestAuthParameters.nonce(), cnonce);
        }
        return a1;
    }

    private String a2(
        MessageDigest messageDigest,
        DigestAuthParameters digestAuthParameters,
        HttpResponse<Void> wwwAuthenticateHttpResponse,
        byte[] body
    ) {
        var method = wwwAuthenticateHttpResponse.request().method();
        var uri = wwwAuthenticateHttpResponse.uri().getPath();
        if (isAuthInt(digestAuthParameters)) {
            return hash(messageDigest, method, uri, hash(messageDigest, body));
        }
        return hash(messageDigest, method, uri);
    }

    private HttpRequest.Builder authenticated(
        HttpRequest.Builder httpRequestBuilder,
        String type,
        String value
    ) {
        return httpRequestBuilder.header("authorization", "%s %s".formatted(type, value));
    }

    private HttpRequest.Builder authenticated(
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest.Builder httpRequestBuilder,
        BasicAuthenticationPolicy basicAuthenticationPolicy
    ) {
        var basicAuthenticationPolicyConfiguration = basicAuthenticationPolicy.getBasic();
        var basicAuthenticationProperties = properties(
            reusableComponents,
            startedTaskDescriptor,
            basicAuthenticationPolicyConfiguration.getBasicAuthenticationProperties(),
            basicAuthenticationPolicyConfiguration.getBasicAuthenticationPolicySecret(),
            BasicAuthenticationProperties.class,
            "basic"
        );
        return authenticatedBasic(
            httpRequestBuilder,
            basicAuthenticationProperties.getUsername(),
            basicAuthenticationProperties.getPassword()
        );
    }

    private HttpRequest.Builder authenticated(
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest.Builder httpRequestBuilder,
        BearerAuthenticationPolicy bearerAuthenticationPolicy
    ) {
        var bearerAuthenticationPolicyConfiguration = bearerAuthenticationPolicy.getBearer();
        var bearerAuthenticationProperties = properties(
            reusableComponents,
            startedTaskDescriptor,
            bearerAuthenticationPolicyConfiguration.getBearerAuthenticationProperties(),
            bearerAuthenticationPolicyConfiguration.getBearerAuthenticationPolicySecret(),
            BearerAuthenticationProperties.class,
            "bearer"
        );
        return authenticated(
            httpRequestBuilder,
            "Bearer",
            bearerAuthenticationProperties.getToken()
        );
    }

    private HttpRequest.Builder authenticated(
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest.Builder httpRequestBuilder,
        byte[] body,
        AuthenticationPolicyUnion authenticationPolicyUnion,
        JsonNode input
    ) {
        var basicAuthenticationPolicy = authenticationPolicyUnion.getBasicAuthenticationPolicy();
        if (basicAuthenticationPolicy != null) {
            return authenticated(
                reusableComponents,
                startedTaskDescriptor,
                httpRequestBuilder,
                basicAuthenticationPolicy
            );
        }
        var bearerAuthenticationPolicy = authenticationPolicyUnion.getBearerAuthenticationPolicy();
        if (bearerAuthenticationPolicy != null) {
            return authenticated(
                reusableComponents,
                startedTaskDescriptor,
                httpRequestBuilder,
                bearerAuthenticationPolicy
            );
        }
        var digestAuthenticationPolicy = authenticationPolicyUnion.getDigestAuthenticationPolicy();
        if (digestAuthenticationPolicy != null) {
            return authenticated(
                reusableComponents,
                startedTaskDescriptor,
                httpRequestBuilder,
                body,
                digestAuthenticationPolicy
            );
        }
        var oAuth2AuthenticationPolicy = authenticationPolicyUnion.getOAuth2AuthenticationPolicy();
        if (oAuth2AuthenticationPolicy != null) {
            return authenticated(
                reusableComponents,
                startedTaskDescriptor,
                httpRequestBuilder,
                input,
                oAuth2AuthenticationPolicy
            );
        }
        return authenticated(
            reusableComponents,
            startedTaskDescriptor,
            httpRequestBuilder,
            input,
            authenticationPolicyUnion.getOpenIdConnectAuthenticationPolicy()
        );
    }

    private HttpRequest.Builder authenticated(
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest.Builder httpRequestBuilder,
        byte[] body,
        DigestAuthenticationPolicy digestAuthenticationPolicy
    ) {
        var digestAuthenticationPolicyConfiguration = digestAuthenticationPolicy.getDigest();
        var digestAuthenticationProperties = properties(
            reusableComponents,
            startedTaskDescriptor,
            digestAuthenticationPolicyConfiguration.getDigestAuthenticationProperties(),
            digestAuthenticationPolicyConfiguration.getDigestAuthenticationPolicySecret(),
            DigestAuthenticationProperties.class,
            "digest"
        );
        var wwwAuthenticateHttpResponse = wwwAuthenticateHttpResponse(
            startedTaskDescriptor,
            httpRequestBuilder
        );
        var digestAuthParameters = digestAuthParameters(wwwAuthenticateHttpResponse).orElseThrow(
            () -> digestAuthenticationFailure(startedTaskDescriptor)
        );
        var cnonce = cnonce();
        var nc = "00000001";
        var messageDigest = messageDigest(startedTaskDescriptor, digestAuthParameters);
        return authenticated(
            httpRequestBuilder,
            "Digest",
            """
            username="%s", realm="%s", uri="%s", algorithm=%s, nonce="%s"%s, response="%s"%s, userhash=%s\
            """.formatted(
                userHash(messageDigest, digestAuthParameters, digestAuthenticationProperties),
                digestAuthParameters.realm(),
                wwwAuthenticateHttpResponse.uri().getPath(),
                digestAuthParameters.algorithm(),
                digestAuthParameters.nonce(),
                digestAuthParameters
                    .qualityOfProtection()
                    .map(qualityOfProtection ->
                        """
                        , nc=%s, cnonce="%s", qop=%s\
                        """.formatted(nc, cnonce, qualityOfProtection)
                    )
                    .orElse(""),
                response(
                    messageDigest,
                    digestAuthParameters,
                    a1(messageDigest, digestAuthParameters, digestAuthenticationProperties, cnonce),
                    a2(messageDigest, digestAuthParameters, wwwAuthenticateHttpResponse, body),
                    nc,
                    cnonce
                ),
                digestAuthParameters.opaque().map(", opaque=\"%s\""::formatted).orElse(""),
                digestAuthParameters.isUserHash()
            )
        );
    }

    private HttpRequest.Builder authenticated(
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest.Builder httpRequestBuilder,
        JsonNode input,
        OAuth2AuthenticationPolicy oAuth2AuthenticationPolicy
    ) {
        var oAuth2AuthenticationPolicyConfiguration = oAuth2AuthenticationPolicy.getOauth2();
        var oAuth2ConnectAuthenticationProperties = properties(
            reusableComponents,
            startedTaskDescriptor,
            oAuth2AuthenticationPolicyConfiguration.getOAuth2ConnectAuthenticationProperties(),
            oAuth2AuthenticationPolicyConfiguration.getOAuth2AuthenticationPolicySecret(),
            OAuth2ConnectAuthenticationProperties.class,
            "oauth2"
        );
        var endpoints = Objects.requireNonNullElseGet(
            oAuth2ConnectAuthenticationProperties.getEndpoints(),
            OAuth2AuthenticationPropertiesEndpoints::new
        );
        return authenticated(
            startedTaskDescriptor,
            httpRequestBuilder,
            authorityUri(
                startedTaskDescriptor,
                input,
                oAuth2ConnectAuthenticationProperties,
                endpoints.getToken()
            ),
            authorityUri(
                startedTaskDescriptor,
                input,
                oAuth2ConnectAuthenticationProperties,
                endpoints.getIntrospection()
            ),
            oAuth2ConnectAuthenticationProperties
        );
    }

    private HttpRequest.Builder authenticated(
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest.Builder httpRequestBuilder,
        JsonNode input,
        OpenIdConnectAuthenticationPolicy openIdConnectAuthenticationPolicy
    ) {
        var openIdConnectAuthenticationPolicyConfiguration =
            openIdConnectAuthenticationPolicy.getOidc();
        var openIdConnectAuthenticationProperties = properties(
            reusableComponents,
            startedTaskDescriptor,
            openIdConnectAuthenticationPolicyConfiguration.getOpenIdConnectAuthenticationProperties(),
            openIdConnectAuthenticationPolicyConfiguration.getOpenIdConnectAuthenticationPolicySecret(),
            OAuth2AuthenticationData.class,
            "oidc"
        );
        var openIdConfigurationResponse = jsonValue(
            startedTaskDescriptor,
            httpResponse(
                startedTaskDescriptor,
                HttpRequest.newBuilder()
                    .uri(
                        authorityUri(
                            startedTaskDescriptor,
                            input,
                            openIdConnectAuthenticationProperties,
                            "/.well-known/openid-configuration"
                        )
                    )
                    .build(),
                HttpResponse.BodyHandlers.ofString()
            ),
            OpenIdConfigurationResponse.class
        );
        return authenticated(
            startedTaskDescriptor,
            httpRequestBuilder,
            openIdConfigurationResponse.tokenEndpoint(),
            openIdConfigurationResponse.introspectionEndpoint(),
            openIdConnectAuthenticationProperties
        );
    }

    // todo caching and refreshing?
    private HttpRequest.Builder authenticated(
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest.Builder httpRequestBuilder,
        URI tokenUri,
        URI introspectionUri,
        OAuth2AuthenticationData oAuth2AuthenticationData
    ) {
        var tokenHttpRequest = authenticatedBasic(
            urlEncoded(
                HttpRequest.newBuilder().uri(tokenUri),
                commonFormParameters(oAuth2AuthenticationData),
                tokenRequestGrantFormParameters(oAuth2AuthenticationData),
                clientAuthenticationFormParameters(
                    startedTaskDescriptor,
                    tokenUri,
                    oAuth2AuthenticationData.getClient()
                )
            ),
            oAuth2AuthenticationData
        );
        var httpResponse = httpResponse(
            startedTaskDescriptor,
            tokenHttpRequest,
            HttpResponse.BodyHandlers.ofString()
        );
        if (httpResponse.statusCode() != 200) {
            throw authenticationFailure(
                startedTaskDescriptor,
                "Token request '%s' failed".formatted(tokenHttpRequest),
                null
            );
        }
        var tokenResponse = jsonValue(startedTaskDescriptor, httpResponse, TokenResponse.class);
        var issuers = oAuth2AuthenticationData.getIssuers();
        if (!issuers.isEmpty()) {
            var issuer = issuer(
                startedTaskDescriptor,
                tokenUri,
                introspectionUri,
                tokenResponse,
                oAuth2AuthenticationData
            );
            if (!issuers.contains(issuer)) {
                throw authenticationFailure(
                    startedTaskDescriptor,
                    "Issuer '%s' is not in %s".formatted(issuer, issuers),
                    null
                );
            }
        }
        return authenticated(
            httpRequestBuilder,
            tokenResponse.tokenType(),
            tokenResponse.accessToken()
        );
    }

    private HttpRequest authenticatedBasic(
        HttpRequest.Builder httpRequestBuilder,
        OAuth2AuthenticationData oAuth2AuthenticationData
    ) {
        if (!isClientCredentialsBasic(oAuth2AuthenticationData)) {
            return httpRequestBuilder.build();
        }
        var oAuth2AuthenticationDataClient = oAuth2AuthenticationData.getClient();
        return authenticatedBasic(
            httpRequestBuilder,
            URLEncoder.encode(oAuth2AuthenticationDataClient.getId(), StandardCharsets.UTF_8),
            URLEncoder.encode(oAuth2AuthenticationDataClient.getSecret(), StandardCharsets.UTF_8)
        ).build();
    }

    private HttpRequest.Builder authenticatedBasic(
        HttpRequest.Builder httpRequestBuilder,
        String username,
        String password
    ) {
        return authenticated(
            httpRequestBuilder,
            "Basic",
            Base64.getEncoder().encodeToString(
                "%s:%s".formatted(username, password).getBytes(StandardCharsets.UTF_8)
            )
        );
    }

    private ApplicationFailure authenticationFailure(
        StartedTaskDescriptor startedTaskDescriptor,
        String detail,
        Exception cause
    ) {
        return applicationFailures.applicationFailure(
            new ErrorDescriptor(
                Errors.AUTHENTICATION,
                startedTaskDescriptor,
                "Authentication failed",
                detail
            ),
            cause
        );
    }

    private AuthenticationPolicyUnion authenticationPolicyUnion(
        ReusableComponents reusableComponents,
        ReferenceableAuthenticationPolicy referenceableAuthenticationPolicy
    ) {
        var authenticationPolicyReference =
            referenceableAuthenticationPolicy.getAuthenticationPolicyReference();
        if (authenticationPolicyReference != null) {
            return reusableComponents
                .authenticationPolicies()
                .get(authenticationPolicyReference.getUse());
        }
        return referenceableAuthenticationPolicy.getAuthenticationPolicy();
    }

    private URI authorityUri(
        StartedTaskDescriptor startedTaskDescriptor,
        JsonNode input,
        OAuth2AuthenticationData oAuth2AuthenticationData,
        String uri
    ) {
        return URI.create(
            uris.uri(startedTaskDescriptor, oAuth2AuthenticationData.getAuthority(), input) + uri
        );
    }

    private String clientAssertion(
        StartedTaskDescriptor startedTaskDescriptor,
        URI tokenUri,
        OAuth2AuthenticationDataClient oAuth2AuthenticationDataClient
    ) {
        var assertion = oAuth2AuthenticationDataClient.getAssertion();
        if (assertion != null) {
            return assertion;
        }
        var now = Instant.now(clock);
        var signedJWT = new SignedJWT(
            new JWSHeader.Builder(JWSAlgorithm.HS256).build(),
            new JWTClaimsSet.Builder()
                .issuer(oAuth2AuthenticationDataClient.getId())
                .subject(oAuth2AuthenticationDataClient.getId())
                .audience(tokenUri.toString())
                .jwtID(uuids.uuidV4().toString())
                .issueTime(Date.from(now))
                .expirationTime(Date.from(now.plusSeconds(60)))
                .build()
        );
        sign(startedTaskDescriptor, signedJWT, oAuth2AuthenticationDataClient);
        return signedJWT.serialize();
    }

    private Map.Entry<String, String> clientAssertionEntry(String assertion) {
        return Map.entry("client_assertion", assertion);
    }

    private List<Map.Entry<String, String>> clientAuthenticationFormParameters(
        StartedTaskDescriptor startedTaskDescriptor,
        URI tokenUri,
        OAuth2AuthenticationDataClient oAuth2AuthenticationDataClient
    ) {
        var parameters = new ArrayList<Map.Entry<String, String>>();
        switch (oAuth2AuthenticationDataClient.getAuthentication()) {
            case CLIENT_SECRET_BASIC -> {
                // empty
            }
            case CLIENT_SECRET_POST -> {
                // todo schema check
                parameters.add(clientIdEntry(oAuth2AuthenticationDataClient).orElseThrow());
                parameters.add(
                    Map.entry("client_secret", oAuth2AuthenticationDataClient.getSecret())
                );
            }
            case CLIENT_SECRET_JWT -> {
                // todo schema check
                parameters.add(clientIdEntry(oAuth2AuthenticationDataClient).orElseThrow());
                parameters.add(jwtBearerClientAssertionTypeEntry());
                parameters.add(
                    clientAssertionEntry(
                        clientAssertion(
                            startedTaskDescriptor,
                            tokenUri,
                            oAuth2AuthenticationDataClient
                        )
                    )
                );
            }
            case PRIVATE_KEY_JWT -> {
                parameters.add(jwtBearerClientAssertionTypeEntry());
                parameters.add(clientAssertionEntry(oAuth2AuthenticationDataClient.getAssertion()));
            }
            case NONE -> clientIdEntry(oAuth2AuthenticationDataClient).ifPresent(parameters::add);
        }
        return parameters;
    }

    private Optional<Map.Entry<String, String>> clientIdEntry(
        OAuth2AuthenticationDataClient oAuth2AuthenticationDataClient
    ) {
        return Optional.ofNullable(oAuth2AuthenticationDataClient.getId()).map(clientId ->
            Map.entry("client_id", clientId)
        );
    }

    private String cnonce() {
        var cnonceBytes = new byte[8];
        random.nextBytes(cnonceBytes);
        return HexFormat.of().formatHex(cnonceBytes);
    }

    private List<Map.Entry<String, String>> commonFormParameters(
        OAuth2AuthenticationData oAuth2AuthenticationData
    ) {
        var formParameters = new ArrayList<Map.Entry<String, String>>();
        var scopes = oAuth2AuthenticationData.getScopes();
        if (!scopes.isEmpty()) {
            formParameters.add(Map.entry("scope", String.join(" ", new HashSet<>(scopes))));
        }
        for (var audience : oAuth2AuthenticationData.getAudiences()) {
            formParameters.add(Map.entry("audience", audience));
        }
        return formParameters;
    }

    private ApplicationFailure digestAuthenticationFailure(
        StartedTaskDescriptor startedTaskDescriptor
    ) {
        return authenticationFailure(
            startedTaskDescriptor,
            "Endpoint did not issue a Digest challenge",
            null
        );
    }

    private Optional<DigestAuthParameters> digestAuthParameters(HttpResponse<Void> httpResponse) {
        return httpResponse
            .headers()
            .allValues("www-authenticate")
            .stream()
            .map(header -> header.split("Digest"))
            .flatMap(Stream::of)
            .filter(header -> !header.isEmpty())
            .map(this::digestAuthParameters)
            .max(Comparator.comparing(DigestAuthParameters::algorithm));
    }

    private DigestAuthParameters digestAuthParameters(String header) {
        return new DigestAuthParameters(
            unquotedParameter(header, "algorithm")
                .map(DigestAuthParameters.Algorithm::from)
                .orElse(DigestAuthParameters.Algorithm.MD5),
            unquotedParameter(header, "qop").map(DigestAuthParameters.QualityOfProtection::from),
            quotedParameter(header, "realm").orElseThrow(),
            quotedParameter(header, "nonce").orElseThrow(),
            quotedParameter(header, "opaque"),
            unquotedParameter(header, "userhash").map(Boolean::parseBoolean).orElse(Boolean.FALSE)
        );
    }

    private String hash(MessageDigest messageDigest, byte[] bytes) {
        messageDigest.reset();
        return HexFormat.of().formatHex(messageDigest.digest(bytes));
    }

    private String hash(MessageDigest messageDigest, String... inputs) {
        return hash(messageDigest, String.join(":", inputs).getBytes(StandardCharsets.UTF_8));
    }

    private <T> HttpResponse<T> httpResponse(
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest httpRequest,
        HttpResponse.BodyHandler<T> bodyPublisher
    ) {
        try {
            return httpClient.send(httpRequest, bodyPublisher);
        } catch (IOException e) {
            throw requestFailedAuthenticationFailure(startedTaskDescriptor, httpRequest, e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw requestFailedAuthenticationFailure(startedTaskDescriptor, httpRequest, e);
        }
    }

    private boolean isAuthInt(DigestAuthParameters digestAuthParameters) {
        return digestAuthParameters
            .qualityOfProtection()
            .map(DigestAuthParameters.QualityOfProtection.AUTH_INT::equals)
            .orElse(Boolean.FALSE);
    }

    private boolean isClientCredentialsBasic(OAuth2AuthenticationData oAuth2AuthenticationData) {
        return (
            oAuth2AuthenticationData.getGrant() ==
                OAuth2AuthenticationData.OAuth2AuthenticationDataGrant.CLIENT_CREDENTIALS &&
            oAuth2AuthenticationData.getClient().getAuthentication() ==
                OAuth2AuthenticationDataClient.ClientAuthentication.CLIENT_SECRET_BASIC
        );
    }

    private String issuer(
        StartedTaskDescriptor startedTaskDescriptor,
        URI tokenUri,
        URI introspectionUri,
        TokenResponse tokenResponse,
        OAuth2AuthenticationData oAuth2AuthenticationData
    ) {
        var introspectionResponse = jsonValue(
            startedTaskDescriptor,
            httpResponse(
                startedTaskDescriptor,
                authenticatedBasic(
                    urlEncoded(
                        HttpRequest.newBuilder().uri(introspectionUri),
                        commonFormParameters(oAuth2AuthenticationData),
                        clientAuthenticationFormParameters(
                            startedTaskDescriptor,
                            tokenUri,
                            oAuth2AuthenticationData.getClient()
                        ),
                        List.of(
                            Map.entry("token", tokenResponse.accessToken()),
                            Map.entry("token_type_hint", "access_token")
                        )
                    ),
                    oAuth2AuthenticationData
                ),
                HttpResponse.BodyHandlers.ofString()
            ),
            IntrospectionResponse.class
        );
        if (!introspectionResponse.active()) {
            throw authenticationFailure(
                startedTaskDescriptor,
                "Authority issued inactive token",
                null
            );
        }
        return introspectionResponse.issuer();
    }

    private <T> T jsonValue(
        StartedTaskDescriptor startedTaskDescriptor,
        HttpResponse<String> httpResponse,
        Class<T> type
    ) {
        try {
            return objectMapper.readValue(httpResponse.body(), type);
        } catch (IOException e) {
            throw authenticationFailure(
                startedTaskDescriptor,
                "Could not parse to '%s':%n%s".formatted(type, httpResponse.body()),
                e
            );
        }
    }

    private Map.Entry<String, String> jwtBearerClientAssertionTypeEntry() {
        return Map.entry(
            "client_assertion_type",
            "urn:ietf:params:oauth:client-assertion-type:jwt-bearer"
        );
    }

    private MessageDigest messageDigest(
        StartedTaskDescriptor startedTaskDescriptor,
        DigestAuthParameters digestAuthParameters
    ) {
        var algorithm = digestAuthParameters.algorithm().messageDigestName();
        try {
            return MessageDigest.getInstance(algorithm);
        } catch (NoSuchAlgorithmException e) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    Errors.RUNTIME,
                    startedTaskDescriptor,
                    "Could not create MessageDigest",
                    "Algorithm '%s' is not found".formatted(algorithm)
                ),
                e
            );
        }
    }

    private <T> T properties(
        ReusableComponents reusableComponents,
        StartedTaskDescriptor startedTaskDescriptor,
        T properties,
        SecretBasedAuthenticationPolicy secretBasedAuthenticationPolicy,
        Class<T> type,
        String policyName
    ) {
        if (properties != null) {
            return properties;
        }
        try {
            return objectMapper.convertValue(
                reusableComponents.secrets().get(secretBasedAuthenticationPolicy.getUse()),
                type
            );
        } catch (IllegalArgumentException e) {
            throw applicationFailures.applicationFailure(
                new ErrorDescriptor(
                    ErrorDescriptor.Standard.CONFIGURATION,
                    startedTaskDescriptor,
                    "Invalid secret for authentication policy",
                    "Secret '%s' cannot be used as an '%s' policy".formatted(
                        secretBasedAuthenticationPolicy.getUse(),
                        policyName
                    )
                ),
                e
            );
        }
    }

    private Optional<String> quotedParameter(String header, String name) {
        return value(header, "%s=\"(?<value>[^\"]+)\"".formatted(name));
    }

    private ApplicationFailure requestFailedAuthenticationFailure(
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest httpRequest,
        Exception cause
    ) {
        return authenticationFailure(
            startedTaskDescriptor,
            "Request '%s' failed".formatted(httpRequest),
            cause
        );
    }

    private String response(
        MessageDigest messageDigest,
        DigestAuthParameters digestAuthParameters,
        String a1,
        String a2,
        String nc,
        String cnonce
    ) {
        return digestAuthParameters
            .qualityOfProtection()
            .map(qualityOfProtection ->
                hash(
                    messageDigest,
                    a1,
                    digestAuthParameters.nonce(),
                    nc,
                    cnonce,
                    qualityOfProtection.toString(),
                    a2
                )
            )
            .orElseGet(() -> hash(messageDigest, a1, digestAuthParameters.nonce(), a2));
    }

    private void sign(
        StartedTaskDescriptor startedTaskDescriptor,
        SignedJWT signedJWT,
        OAuth2AuthenticationDataClient oAuth2AuthenticationDataClient
    ) {
        try {
            signedJWT.sign(
                new MACSigner(
                    oAuth2AuthenticationDataClient.getSecret().getBytes(StandardCharsets.UTF_8)
                )
            );
        } catch (JOSEException e) {
            throw authenticationFailure(startedTaskDescriptor, "Could not sign JWT assertion", e);
        }
    }

    private List<Map.Entry<String, String>> tokenRequestGrantFormParameters(
        OAuth2AuthenticationData oAuth2AuthenticationData
    ) {
        var grant = oAuth2AuthenticationData.getGrant();
        var formParameters = new ArrayList<Map.Entry<String, String>>();
        formParameters.add(Map.entry("grant_type", grant.value()));
        switch (grant) {
            case CLIENT_CREDENTIALS -> {
                // empty
            }
            case PASSWORD -> {
                formParameters.add(Map.entry("username", oAuth2AuthenticationData.getUsername()));
                formParameters.add(Map.entry("password", oAuth2AuthenticationData.getPassword()));
            }
            case URN_IETF_PARAMS_OAUTH_GRANT_TYPE_TOKEN_EXCHANGE -> {
                var subject = oAuth2AuthenticationData.getSubject();
                var actor = oAuth2AuthenticationData.getActor();
                formParameters.add(Map.entry("subject_token", subject.getToken()));
                formParameters.add(Map.entry("subject_token_type", subject.getType()));
                formParameters.add(Map.entry("actor_token", actor.getToken()));
                formParameters.add(Map.entry("actor_token_type", actor.getType()));
            }
            case REFRESH_TOKEN, AUTHORIZATION_CODE -> {
                // todo schema check
            }
        }
        return formParameters;
    }

    private Optional<String> unquotedParameter(String header, String name) {
        return value(header, "%s=(?<value>[^,]+)".formatted(name));
    }

    @SafeVarargs
    private HttpRequest.Builder urlEncoded(
        HttpRequest.Builder httpRequestBuilder,
        List<Map.Entry<String, String>>... parameters
    ) {
        return httpRequestBuilder
            .POST(HttpRequest.BodyPublishers.ofString(urlEncodedBody(parameters)))
            .header("content-type", "application/x-www-form-urlencoded");
    }

    @SafeVarargs
    private String urlEncodedBody(List<Map.Entry<String, String>>... parameters) {
        return Stream.of(parameters)
            .flatMap(Collection::stream)
            .map(entry ->
                "%s=%s".formatted(
                    URLEncoder.encode(entry.getKey(), StandardCharsets.UTF_8),
                    URLEncoder.encode(entry.getValue(), StandardCharsets.UTF_8)
                )
            )
            .collect(Collectors.joining("&"));
    }

    private String userHash(
        MessageDigest messageDigest,
        DigestAuthParameters digestAuthParameters,
        DigestAuthenticationProperties digestAuthenticationProperties
    ) {
        if (digestAuthParameters.isUserHash()) {
            return hash(
                messageDigest,
                digestAuthenticationProperties.getUsername(),
                digestAuthParameters.realm()
            );
        }
        return digestAuthenticationProperties.getUsername();
    }

    private Optional<String> value(String header, String pattern) {
        var matcher = Pattern.compile(pattern).matcher(header);
        if (!matcher.find()) {
            return Optional.empty();
        }
        return Optional.of(matcher.group("value"));
    }

    private HttpResponse<Void> wwwAuthenticateHttpResponse(
        StartedTaskDescriptor startedTaskDescriptor,
        HttpRequest.Builder httpRequestBuilder
    ) {
        var httpResponse = httpResponse(
            startedTaskDescriptor,
            httpRequestBuilder
                .copy()
                .method(httpRequestBuilder.build().method(), HttpRequest.BodyPublishers.noBody())
                .build(),
            HttpResponse.BodyHandlers.discarding()
        );
        if (httpResponse.statusCode() != 401) {
            throw digestAuthenticationFailure(startedTaskDescriptor);
        }
        return httpResponse;
    }

    private record DigestAuthParameters(
        Algorithm algorithm,
        Optional<QualityOfProtection> qualityOfProtection,
        String realm,
        String nonce,
        Optional<String> opaque,
        boolean isUserHash
    ) {
        enum Algorithm {
            MD5_SESS("MD5-sess", "MD5"),
            MD5(MD5_SESS.messageDigestName, MD5_SESS.messageDigestName),
            SHA_256_SESS("SHA-256-sess", "SHA-256"),
            SHA_256(SHA_256_SESS.messageDigestName, SHA_256_SESS.messageDigestName),
            SHA_512_256_SESS("SHA-512-256-sess", "SHA-512/256"),
            SHA_512_256("SHA-512-256", SHA_512_256_SESS.messageDigestName);

            static Algorithm from(String name) {
                return Stream.of(values())
                    .filter(algorithm -> algorithm.name.equals(name))
                    .findAny()
                    .orElseThrow();
            }

            private final String name;

            private final String messageDigestName;

            Algorithm(String name, String messageDigestName) {
                this.name = name;
                this.messageDigestName = messageDigestName;
            }

            @Override
            public String toString() {
                return name;
            }

            boolean isSess() {
                return name.endsWith("-sess");
            }

            String messageDigestName() {
                return messageDigestName;
            }
        }

        enum QualityOfProtection {
            AUTH,
            AUTH_INT;

            static QualityOfProtection from(String name) {
                return Stream.of(values())
                    .filter(qualityOfProtection -> qualityOfProtection.toString().equals(name))
                    .findAny()
                    .orElseThrow();
            }

            @Override
            public String toString() {
                return name().toLowerCase(Locale.ROOT).replace('_', '-');
            }
        }
    }

    private record IntrospectionResponse(boolean active, @JsonProperty("iss") String issuer) {}

    private record OpenIdConfigurationResponse(
        @JsonProperty("token_endpoint") URI tokenEndpoint,
        @JsonProperty("introspection_endpoint") URI introspectionEndpoint
    ) {}

    private record TokenResponse(
        @JsonProperty("access_token") String accessToken,
        @JsonProperty("token_type") String tokenType
    ) {}
}
